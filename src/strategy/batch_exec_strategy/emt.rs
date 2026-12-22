//! A shares and ETFs at the Eastmoney EMT counter, on the shared `lot_exec`
//! lanes, one per security.
//!
//! Takes the opposite best price with short-lived limit orders, or spreads a
//! target with the Paced TWAP schedule. Order checks, T+1 and the ETF baskets
//! are in `cn_equity`.
mod convert;
mod plan;
mod targets;

use std::{
    cell::RefCell,
    collections::{BTreeMap, HashSet},
    time::{Duration, Instant},
};

use anyhow::{ensure, Context, Result};
use cn_equity::emt::{
    account::{Limits, News, Rules},
    desk::{name, security, Desk, DeskConfig, Link, Payload},
    local::{LocalBooks, Quote, SERVICES},
    normalize::Market as EmtMarket,
    process,
    sdk::{text, EMTOrderInfo, EMTTradeReport},
    trade::{listing, parse_symbol, yuan_e4, FillKind, Order as EmtOrder, OrderSide},
};
use log::{info, warn};
use order_common::{
    cqg_updates::{Identity, NativeDetails, OrderFact, TradeFact},
    ExecutionType, Order, OrderStatus, OrderType, Side, TimeInForce, TradingVenue,
};
use persist_common::{record_extension::RecordExtension, UnifiedOrderRecord};
use runtime_common::{redis_client::RedisSettings, time_util::get_timestamp_us};

use self::{convert::Conversions, plan::Config};
use super::{
    lot_exec::{
        self, publish_record, AccountPosition, Backend, Backoff, EvidenceError, Reservations,
        Round, Ticket, SECOND,
    },
    paced::{self, PacedState},
};
use crate::pre_trade::{
    batch_exec_config::BatchExecConfigReloader, exec_position_ledger::UNALLOCATED, PersistChannel,
};

type Key = (EmtMarket, [u8; 6]);

// `EMT_ORDER_STATUS`.
const ALL_TRADED: i32 = 1;
const PART_TRADED: i32 = 2;
const PART_CANCELED: i32 = 3;
const CANCELED: i32 = 5;
const REJECTED: i32 = 6;

/// How often everything is reviewed without an account event.
const REVIEW_US: i64 = 1_000;
const TICK_BUDGET: usize = 4_096;

#[derive(Clone, Copy, PartialEq)]
struct Decision {
    target: i128,
    side: Side,
    shares: i64,
    price_e4: i64,
    /// Best bid and ask.
    quote: (i64, i64),
}

type Send = Box<dyn Fn(&mut Desk, &Payload) -> Result<()>>;
type Persist = Box<dyn Fn(&UnifiedOrderRecord) -> std::result::Result<(), String>>;
/// The account and the ways to `emt_engine` and `persist_manager`.
struct Port {
    desk: Desk,
    send: Send,
    persist: Persist,
}

thread_local! {
    static PORT: RefCell<Option<Port>> = const { RefCell::new(None) };
    static STATE: RefCell<Option<State>> = const { RefCell::new(None) };
}
fn with_port<R>(operation: impl FnOnce(&mut Port) -> Result<R>) -> Result<R> {
    PORT.with(|port| operation(port.borrow_mut().as_mut().context("EMT is not running")?))
}
fn with_state<R>(operation: impl FnOnce(&mut State) -> R) -> Option<R> {
    STATE.with(|state| state.borrow_mut().as_mut().map(operation))
}

#[derive(Default)]
struct Emt;
type Contract = lot_exec::Contract<Emt>;
type Exec = lot_exec::Exec<Emt>;

impl Backend for Emt {
    type Config = Config;
    type Decision = Decision;
    type Request = Payload;
    const LABEL: &'static str = "EMT";
    const ORDER: &'static str = "order";
    const ORDER_KEY: &'static str = "emt_order";

    fn reason_code(reason: &str) -> &'static str {
        if reason == PLACE {
            "place"
        } else {
            "wait"
        }
    }
    fn retry_interval_ms(config: &Config, _: &str) -> u32 {
        config.retry_interval_ms
    }
    /// The counter's reference has 32 bits.
    fn new_id() -> i64 {
        let bytes = *uuid::Uuid::new_v4().as_bytes();
        let id = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        i64::from(id.max(1))
    }
    fn prepare_order(order: &Order, _: i64, _: i64) -> Result<Payload> {
        let (market, symbol) = security(&order.symbol)?;
        let order = EmtOrder {
            client_ref: order.client_order_id.try_into()?,
            market,
            symbol,
            side: if order.side.is_buy() {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            price_e4: yuan_e4(order.price)?,
            quantity: order.quantity as i64,
        };
        with_port(|port| port.desk.place(&order, Instant::now()))
    }
    fn prepare_cancel(order: &Order, _: i64) -> Result<Payload> {
        let id = order.exchange_order_id.context("no EMT order ID yet")?;
        Desk::cancel(order.client_order_id.try_into()?, id as u64)
    }
    fn publish(_: i64, _: TradingVenue, request: &Payload) -> Result<()> {
        with_port(|port| (port.send)(&mut port.desk, request))
    }
    // Nothing else in this process looks at orders.
    fn track(_: &Order) {}
    fn untrack(_: i64) {}
    fn is_tracked(_: i64) -> bool {
        false
    }
    /// `Link::send` fails only before delivery.
    fn delivery_unconfirmed(_: &anyhow::Error) -> bool {
        false
    }
    /// The desk reconciles orders and fills by itself.
    fn query(_: &Order, _: bool) -> Result<()> {
        Ok(())
    }
    fn on_order_terminal(_: i64) {}
    fn persist(record: &UnifiedOrderRecord) -> std::result::Result<(), String> {
        with_port(|port| Ok((port.persist)(record))).map_err(|error| error.to_string())?
    }
    fn local_extension(_: Option<&str>) -> std::result::Result<Option<RecordExtension>, String> {
        Ok(None)
    }
    fn order_extension(_: &OrderFact) -> Option<RecordExtension> {
        None
    }
    fn trade_extension(_: &TradeFact) -> Option<RecordExtension> {
        None
    }
}

const PLACE: &str = "place order";

pub async fn run(venue: TradingVenue, redis: RedisSettings, interval: Duration) -> Result<()> {
    let config = Config::load()?;
    let busy_poll = config.busy_poll;
    let desk = Desk::new(&config.account, Instant::now())?;
    let link = std::rc::Rc::new(Link::open("exec_pre_trade", &process::namespace()?)?);
    let sender = link.clone();
    let send: Send = Box::new(move |desk, payload| sender.send(desk, payload));
    let persist: Persist = Box::new(|record| {
        PersistChannel::with(|channel| channel.try_publish_uniform_order(record))
    });
    PORT.with(|port| {
        *port.borrow_mut() = Some(Port {
            desk,
            send,
            persist,
        })
    });
    STATE.with(|state| *state.borrow_mut() = Some(State::new(venue, config)));
    let mut reload = tokio::task::spawn_local(targets::reload(redis, interval));
    let mut books = None;
    let result = loop {
        if reload.is_finished() {
            break (&mut reload)
                .await
                .context("EMT target task failed")
                .and_then(|result| result);
        }
        if let Err(error) = round(&link, &mut books) {
            break Err(error);
        }
        process::idle(busy_poll);
        tokio::task::yield_now().await;
    };
    reload.abort();
    STATE.with(|state| *state.borrow_mut() = None);
    PORT.with(|port| *port.borrow_mut() = None);
    result
}

fn round(link: &Link, books: &mut Option<LocalBooks>) -> Result<()> {
    if let Some(books) = books {
        books.poll(TICK_BUDGET, |_, _| {})?;
    }
    let (busy, log, news) = with_port(|port| {
        let busy = link.poll(&mut port.desk, Instant::now())?;
        Ok((busy, port.desk.take_log(), port.desk.take_news()))
    })?;
    for line in log {
        info!("EMT account: {line}");
    }
    let now = get_timestamp_us();
    with_state(|state| {
        for news in news {
            state.on_news(news, now);
        }
        if state.started && !busy && now < state.reviewed_us + REVIEW_US {
            return Ok(());
        }
        state.reviewed_us = now;
        state.drive(now, |(market, symbol)| {
            books.as_ref()?.quote(market, &symbol)
        })
    })
    .context("EMT is not running")??;
    if books.is_none() {
        // The basket stocks are known only now. Without the ticks before, the
        // books start from snapshots.
        if let Some(lanes) =
            with_state(|state| state.started.then(|| state.lanes.clone())).flatten()
        {
            *books = Some(LocalBooks::open(
                SERVICES,
                lanes.into_iter().map(|lane| lane.1),
            )?);
        }
    }
    Ok(())
}

/// A target being spread over time, on the clock of `trading_clock`.
#[derive(Default)]
struct Parent {
    target: Option<i128>,
    end: i64,
    schedule: PacedState,
}

struct State {
    exec: Exec,
    started: bool,
    reviewed_us: i64,
    /// Every security that may be traded, by symbol.
    lanes: Vec<(String, Key)>,
    /// Orders of an earlier run, which are canceled at the start.
    leftover: HashSet<u64>,
    leftover_at: i64,
    conversions: Conversions,
    /// Minutes to spread a strategy's targets over; `None` takes at once.
    minutes: BTreeMap<String, Option<i64>>,
    parents: BTreeMap<String, Parent>,
}

impl State {
    fn new(venue: TradingVenue, config: Config) -> Self {
        Self {
            exec: Exec::new(venue, config),
            started: false,
            reviewed_us: 0,
            lanes: Vec::new(),
            leftover: HashSet::new(),
            leftover_at: 0,
            conversions: Conversions::default(),
            minutes: BTreeMap::new(),
            parents: BTreeMap::new(),
        }
    }

    fn import(&mut self, strategy: String, document: targets::Document) {
        let last = self.exec.revisions.get(&strategy);
        if document
            .revision
            .zip(last)
            .is_none_or(|(next, &last)| next >= last)
        {
            self.minutes.insert(strategy.clone(), document.minutes);
            self.conversions
                .wanted
                .insert(strategy.clone(), document.convert);
        }
        let row = (strategy, document.revision, document.targets);
        self.exec.import_targets(vec![row]);
    }

    fn on_news(&mut self, news: News, now: i64) {
        if !self.started {
            return; // The first positions include it.
        }
        let result = match news {
            News::Order(raw) => self.on_order(&raw, now),
            News::Trade(raw, side) => self.on_trade(&raw, side, now),
            News::Refused { client_ref, code } => {
                let id = i64::from(client_ref);
                for (symbol, lane) in &mut self.exec.contracts {
                    if lane.discard(id, now) {
                        warn!("EMT order refused symbol={symbol} client_id={id} code={code}");
                    }
                }
                self.conversions.refused(client_ref, now);
                Ok(())
            }
        };
        if let Err(error) = result {
            warn!("EMT report ignored: {error:#}");
        }
    }

    fn on_order(&mut self, raw: &EMTOrderInfo, now: i64) -> Result<()> {
        let status = raw.order_status;
        let side = match OrderSide::from_sdk(raw.side)? {
            OrderSide::Buy => Side::Buy,
            OrderSide::Sell => Side::Sell,
            OrderSide::Create | OrderSide::Redeem => {
                self.conversions.on_order(raw.order_client_id, status, now);
                return Ok(());
            }
        };
        let symbol = name(listing(raw.market, &raw.ticker)?);
        let Some(lane) = self.exec.contracts.get(&symbol) else {
            return Ok(());
        };
        let (status, execution) = match status {
            ALL_TRADED => (OrderStatus::Filled, ExecutionType::Trade),
            PART_TRADED => (OrderStatus::PartiallyFilled, ExecutionType::Trade),
            PART_CANCELED | CANCELED => (OrderStatus::Canceled, ExecutionType::Canceled),
            REJECTED => (OrderStatus::Canceled, ExecutionType::Rejected),
            _ => (OrderStatus::New, ExecutionType::New),
        };
        let identity = identity(
            self.exec.venue,
            lane,
            symbol,
            raw.order_client_id,
            raw.order_emt_id,
        );
        self.exec.lifecycle(&OrderFact {
            identity,
            event_us: now,
            received_us: now,
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::DAY,
            post_only: false,
            price: raw.price,
            qty: raw.quantity.try_into()?,
            filled: raw.qty_traded.try_into()?,
            remaining: None,
            status,
            execution,
            native_status: raw.order_status as u32,
            native: NativeDetails::default(),
            amendment: None,
            reconciling: false,
        });
        Ok(())
    }

    fn on_trade(&mut self, raw: &EMTTradeReport, side: OrderSide, now: i64) -> Result<()> {
        let symbol = name(listing(raw.market, &raw.ticker)?);
        let Some(lane) = self.exec.contracts.get_mut(&symbol) else {
            return Ok(());
        };
        let (client_ref, order_id) = (raw.order_client_id, raw.order_emt_id);
        let side = match side {
            OrderSide::Buy => Side::Buy,
            OrderSide::Sell => Side::Sell,
            OrderSide::Create | OrderSide::Redeem => {
                let shares =
                    FillKind::from_sdk(raw.trade_type)?.position_delta(side, raw.quantity)?;
                let strategy = self.conversions.owner(client_ref).unwrap_or(UNALLOCATED);
                info!("EMT conversion fill strategy={strategy} symbol={symbol} shares={shares} amount={} client_id={client_ref}", { raw.trade_amount });
                if shares != 0 {
                    let booked = lane.transfer(strategy, shares, now);
                    lane.ledger_fault |= booked.is_err();
                    booked?;
                    self.exec.generation += 1;
                }
                return Ok(());
            }
        };
        let identity = identity(self.exec.venue, lane, symbol, client_ref, order_id);
        let known = lane
            .orders
            .get(&identity.client_order_id)
            .map(|local| &local.fills);
        let known = known.or_else(|| lane.closed.get(&identity.client_order_id));
        let shares: u64 = raw.quantity.try_into()?;
        let filled = known.map_or(0, |fills| fills.filled) + shares;
        let fact = TradeFact {
            identity,
            received_us: now,
            event_us: now,
            trade_us: now,
            trade_id: text(&raw.exec_id),
            fact_id: format!("{order_id}-{}", { raw.report_index }),
            trans_id: raw.report_index,
            reversal_trans_id: None,
            side,
            price: raw.price,
            native: NativeDetails::default(),
            delta: shares as i64,
            filled,
            maker: None,
            commission: None,
        };
        self.exec.fill(fact, |_| Ok(()));
        Ok(())
    }

    /// The first time everything about the account is known.
    fn start(&mut self) -> Result<bool> {
        let (lanes, leftover) = with_port(|port| {
            let live = port.desk.account().live_orders();
            let leftover = live.filter(|(order, ..)| secondary(order));
            Ok((
                port.desk
                    .ready()
                    .then(|| port.desk.securities().collect::<Vec<_>>()),
                leftover.filter_map(|(_, id, _)| id).collect(),
            ))
        })?;
        let Some(lanes) = lanes else {
            return Ok(false);
        };
        self.lanes = lanes.into_iter().map(|key| (name(key), key)).collect();
        self.lanes.sort_unstable();
        for (symbol, _) in &self.lanes {
            self.exec.contracts.entry(symbol.clone()).or_default();
        }
        self.leftover = leftover;
        self.started = true;
        info!(
            "EMT execution started securities={} canceling={}",
            self.lanes.len(),
            self.leftover.len()
        );
        Ok(true)
    }

    fn cancel_leftover(&mut self, live: &[Live], now: i64) {
        self.leftover
            .retain(|id| live.iter().any(|order| order.id == Some(*id)));
        if self.leftover.is_empty() || now < self.leftover_at {
            return;
        }
        self.leftover_at = now + 5 * SECOND;
        for &id in &self.leftover {
            let sent = with_port(|port| {
                let payload = Desk::cancel(Emt::new_id() as u32, id)?;
                (port.send)(&mut port.desk, &payload)
            });
            if let Err(error) = sent {
                warn!("EMT cancel of leftover order {id}: {error:#}");
            }
        }
    }

    fn drive(&mut self, now: i64, quote: impl Fn(Key) -> Option<Quote>) -> Result<()> {
        self.exec.check_evidence()?;
        if !self.started && !self.start()? {
            return Ok(());
        }
        let (ready, positions, live, held) = with_port(|port| {
            let account = port.desk.account();
            let live: Vec<_> = account
                .live_orders()
                .filter(|(order, ..)| secondary(order))
                .map(|(order, id, _)| Live {
                    key: (order.market, order.symbol),
                    client_id: order.client_ref.into(),
                    id,
                })
                .collect();
            let positions: Vec<_> = self
                .lanes
                .iter()
                .map(|lane| account.total(lane.1))
                .collect();
            self.conversions.drive(&mut self.exec, port, now);
            let held = self.conversions.held(&port.desk);
            Ok((port.desk.ready(), positions, live, held))
        })?;
        self.cancel_leftover(&live, now);
        for ((symbol, key), position) in self.lanes.iter().zip(positions) {
            let lane = self.exec.contracts.get_mut(symbol).expect("lane exists");
            // Orders placed outside this process, or left over.
            let foreign = live
                .iter()
                .any(|order| order.key == *key && !lane.orders.contains_key(&order.client_id));
            let observation = AccountPosition::Verified {
                net_contracts: position,
                // Just before what may arrive in this microsecond.
                observed_us: now - 1,
            };
            let working = foreign || held.contains(key) || !lane.pending_orders.is_empty();
            if lane.observe_position(symbol, observation, ready, working, 0) {
                self.exec.generation += 1;
            }
            if lane.targets.is_empty() && lane.pending_orders.is_empty() {
                continue;
            }
            lane.manage_orders(self.exec.venue, symbol, now);
            let round = Round {
                venue: self.exec.venue,
                symbol,
                now,
                observation,
                ready,
                reserved: Reservations::default(),
            };
            let blocked = if held.contains(key) {
                Some("an ETF conversion is moving these shares")
            } else if foreign {
                Some("an order of another client is working")
            } else {
                None
            };
            let parent = self.parents.entry(symbol.clone()).or_default();
            let view = View {
                key: *key,
                blocked,
                quote: quote(*key),
                minutes: &self.minutes,
                config: &self.exec.config,
            };
            if lane.drive(round, view, parent)? {
                self.exec.generation += 1;
            }
        }
        Ok(())
    }
}

struct Live {
    key: Key,
    client_id: i64,
    id: Option<u64>,
}
fn secondary(order: &EmtOrder) -> bool {
    matches!(order.side, OrderSide::Buy | OrderSide::Sell)
}

/// Client ID 0 for an order that is not of this lane.
fn identity(
    venue: TradingVenue,
    lane: &Contract,
    symbol: String,
    client_ref: u32,
    order_id: u64,
) -> Identity {
    let id = i64::from(client_ref);
    let own = lane.orders.contains_key(&id) || lane.closed.contains_key(&id);
    Identity {
        account_id: 0,
        venue,
        symbol,
        public_order_id: order_id as i64,
        client_order_id: if own { id } else { 0 },
        chain_order_id: String::new(),
        order_id: order_id.to_string(),
        original_cl_id: None,
    }
}

/// What a lane needs besides its own state.
struct View<'a> {
    key: Key,
    blocked: Option<&'static str>,
    quote: Option<Quote>,
    minutes: &'a BTreeMap<String, Option<i64>>,
    config: &'a Config,
}

impl Contract {
    fn drive(&mut self, round: Round<'_>, view: View<'_>, parent: &mut Parent) -> Result<bool> {
        let Round {
            venue, symbol, now, ..
        } = round;
        let mut changed = false;
        let decision = (|| {
            if let Some(reason) = view.blocked {
                anyhow::bail!(reason);
            }
            let mid = view.quote.map(|quote| {
                let mid = (quote.bid_e4 + quote.ask_e4) as f64 / 20_000.0;
                (mid, quote.recv_ns / 1_000)
            });
            changed = self.cross(round, mid, publish_record::<Emt>)?;
            self.plan(round, &view, parent)
        })();
        let ticket = match decision {
            Ok(ticket) => ticket,
            Err(error) => {
                if error.is::<EvidenceError>() {
                    return Err(error);
                }
                self.log(symbol, now, &error.to_string(), "");
                return Ok(changed);
            }
        };
        self.log(symbol, now, PLACE, "");
        if let Err(error) = self.send(venue, symbol, now, &ticket, 1) {
            self.submit_again_at = now + SECOND;
            self.log(
                symbol,
                now,
                "dispatch failed",
                format_args!("error={error:#}"),
            );
        }
        Ok(changed)
    }

    fn plan(
        &self,
        round: Round<'_>,
        view: &View<'_>,
        parent: &mut Parent,
    ) -> Result<Ticket<Decision>> {
        let Round { now, .. } = round;
        let config = view.config;
        let (position, verified) = self.execution_position(round)?;
        ensure!(verified, "the position is being reconciled");
        ensure!(self.pending_orders.is_empty(), "an order is working");
        ensure!(now >= self.backoff.until, "waiting after a rejection");
        ensure!(
            now >= self.submit_again_at,
            "waiting after a failed dispatch"
        );
        let target = self.target();
        let gap = i64::try_from(target - i128::from(position))?;
        ensure!(gap != 0, "target reached");
        ensure!(plan::trading(now), "outside continuous trading");
        let quote = view.quote.context("no two-sided quote")?;
        let age = now - quote.recv_ns / 1_000;
        ensure!(age <= config.max_quote_age_ms * 1_000, "the quote is stale");
        let side = if gap > 0 { Side::Buy } else { Side::Sell };
        with_port(|port| {
            let account = port.desk.account();
            let mut room = plan::Room {
                key: view.key,
                rules: account.rules(view.key).context("no rules")?,
                limits: &config.account.limits,
                price_e4: if side.is_buy() {
                    quote.bid_e4
                } else {
                    quote.ask_e4
                },
                cash_e4: account.cash_e4().context("cash is unknown")?,
                sellable: account.available(view.key)?.sellable,
            };
            let maker = match self.minutes(view.minutes, gap) {
                Some(minutes) => self.released(parent, target, gap, minutes, &room, now)?,
                None => None,
            };
            let slippage = config.slippage_ticks * room.rules.tick_e4;
            let (want, life_us) = match maker {
                Some(maker) => maker,
                None => {
                    let upper = Some(room.rules.upper_e4).filter(|&limit| limit > 0);
                    room.price_e4 = if side.is_buy() {
                        (quote.ask_e4 + slippage).min(upper.unwrap_or(i64::MAX))
                    } else {
                        (quote.bid_e4 - slippage).max(room.rules.lower_e4.max(room.rules.tick_e4))
                    };
                    (gap.abs(), config.taker_ttl_ms * 1_000)
                }
            };
            let shares = if side.is_buy() {
                room.buy(want)?
            } else {
                room.sell(want)?
            };
            let decision = Decision {
                target,
                side,
                shares,
                price_e4: room.price_e4,
                quote: (quote.bid_e4, quote.ask_e4),
            };
            let repeated = self
                .no_fill
                .as_ref()
                .is_some_and(|last| last.decision == decision && now < last.retry_at);
            ensure!(!repeated, "the same order just ended without a fill");
            Ok(Ticket {
                side,
                qty: shares as u64,
                price: room.price_e4 as f64 / 10_000.0,
                reduce_only: false,
                valid_until_us: i64::MAX,
                cancel_after_us: now + life_us,
                decision,
            })
        })
    }

    /// Minutes to spread the gap over: the shortest of the strategies behind
    /// it, `None` when one of them takes at once.
    fn minutes(&self, minutes: &BTreeMap<String, Option<i64>>, gap: i64) -> Option<i64> {
        let mut shortest = None;
        for (strategy, target) in self.strategy_targets() {
            let holding = self.ledger.positions().get(&strategy).copied().unwrap_or(0);
            if (target - holding).signum() == gap.signum() {
                let own = minutes.get(&strategy).copied().flatten()?;
                shortest = Some(shortest.map_or(own, |other: i64| other.min(own)));
            }
        }
        shortest
    }

    /// What a paced parent releases now, as shares and the life of the order
    /// at the own best price. `None` when the rest has to be taken.
    fn released(
        &self,
        parent: &mut Parent,
        target: i128,
        gap: i64,
        minutes: i64,
        room: &plan::Room<'_>,
        now: i64,
    ) -> Result<Option<(i64, i64)>> {
        let clock = plan::trading_clock(now);
        if parent.target != Some(target) {
            parent.schedule.reset_parent();
            parent.target = Some(target);
            parent.end = clock + minutes * 60 * SECOND;
        }
        let lot = room.rules.lot;
        let (lots, maximum) = (gap.abs() / lot, room.maximum() / lot);
        let filled_at = plan::trading_clock(self.last_fill_received_us);
        let schedule = &mut parent.schedule;
        let budget = schedule.maker_budget(clock, parent.end, lots, 1, maximum, filled_at);
        // Over, or too small to be split.
        let Some((budget, _)) = budget else {
            return Ok(None);
        };
        ensure!(budget > 0, "waiting for the next release");
        let life = paced::RELEASE_US.min(parent.end - clock);
        Ok(Some((budget.min(maximum) * lot, life)))
    }
}

#[cfg(test)]
mod tests;
