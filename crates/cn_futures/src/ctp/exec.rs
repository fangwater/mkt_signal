//! Strategy-target execution, the domestic counterpart of crypto pre_trade.
//! Exec owns the per-strategy position ledger: it crosses opposite strategy
//! gaps internally at the quote mid, trades only the account net, and
//! attributes each of its own fills when the venue reports it. How the net gap
//! is worked is the per-contract execution algorithm ([`super::algo`]).
//! No network, disk, timers, SDK ownership or predicted position lives here.
use super::algo::{
    Algo, AlgoConfig, ChaseParameters, Command, Commands, ExecutionAlgorithm, LiveOrder,
    LiveOrders, Step,
};
use super::{market_data::TickRecord, strategy::*};
use crate::model::*;
use anyhow::{ensure, Context, Result};
use cn_futures_target::ledger::{Ledger, Row, Transfer, UNALLOCATED};
pub use cn_futures_target::Target;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub source_id: String,
    pub quote_max_age_ms: u64,
    pub retry_interval_ms: u64,
    #[serde(default)]
    pub algorithm: ExecutionAlgorithm,
    #[serde(default)]
    pub chase: ChaseParameters,
    /// Redis hash of hot-reloaded Exec parameters; without it they stay at
    /// their defaults (see [`super::exec_params`]).
    #[serde(default)]
    pub params_redis: Option<super::exec_params::RedisSource>,
    /// Native exchange spreads for ctaker (default). `false` executes every
    /// target as single legs, e.g. while a broker or exchange rejects them.
    #[serde(default = "native_spreads_default")]
    pub native_spreads: bool,
}
fn native_spreads_default() -> bool {
    true
}
impl Settings {
    pub(crate) fn spreads_enabled(&self, venue: Venue) -> bool {
        self.native_spreads
            && venue != Venue::Cffex
            && matches!(
                self.algorithm,
                ExecutionAlgorithm::Ctaker | ExecutionAlgorithm::CtakerSpreadFok
            )
    }

    pub fn algo(&self) -> AlgoConfig {
        AlgoConfig {
            algorithm: self.algorithm,
            chase: self.chase,
        }
    }
    pub fn validate(&self, risk: &RiskLimits) -> Result<()> {
        identifier(&self.source_id)?;
        self.algo().validate()?;
        ensure!(
            (1..=5_000).contains(&self.quote_max_age_ms)
                && (100..=60_000).contains(&self.retry_interval_ms)
                && risk.enable_fak_fok,
            "exec requires a bounded quote age and tested limit/FAK support"
        );
        Ok(())
    }
}

pub(crate) fn validate_target<'a>(
    settings: &Settings,
    target: &'a Target,
    core: &crate::core::TradingCore,
    allow_options: bool,
) -> Result<Vec<(Venue, &'a str, bool)>> {
    target.validate_shape()?;
    ensure!(
        target.source_id == settings.source_id,
        "exec target belongs to another source"
    );
    // No lease or trading day: a target stands until a newer one replaces it.
    ensure!(target.target_revision > 0, "exec target revision invalid");
    let mut contracts = Vec::new();
    for market in target.markets() {
        // Crossing opposite strategy targets needs the contract's quote even at
        // a flat net; held ledger rows are added by the caller.
        let required = needs_contract(
            core,
            venue_of(market)?,
            symbol_of(market)?,
            target.net(market),
        ) || target
            .strategies
            .values()
            .any(|vector| vector.get(market).is_some_and(|lots| *lots != 0));
        let (exchange, symbol) = market.split_once(':').context("missing target venue")?;
        let venue = Venue::parse(exchange)?;
        ensure!(
            is_future_symbol(venue, symbol)
                || (allow_options && option_symbol_parts(venue, symbol).is_some()),
            "invalid exec native contract: {market}"
        );
        contracts.push((venue, symbol, required));
    }
    Ok(contracts)
}

fn venue_of(market: &str) -> Result<Venue> {
    Venue::parse(market.split_once(':').context("missing target venue")?.0)
}
fn symbol_of(market: &str) -> Result<&str> {
    Ok(market.split_once(':').context("missing target venue")?.1)
}

pub(crate) fn needs_contract(
    core: &crate::core::TradingCore,
    venue: Venue,
    symbol: &str,
    lots: i64,
) -> bool {
    lots != 0
        || core.position(venue, symbol, Side::Buy).total()
            != core.position(venue, symbol, Side::Sell).total()
}

fn identifier(value: &str) -> Result<()> {
    ensure!(
        cn_futures_target::valid_id(value),
        "invalid exec source/batch identifier"
    );
    Ok(())
}

/// `EXCHANGE:symbol`, the contract key of targets and the strategy ledger.
pub type Market = Text<96>;

pub struct Exec {
    settings: Settings,
    fixed_scope: Option<FixedScope>,
    /// The standing target; kept across MD reconnects and order rejections.
    target: Option<Arc<Target>>,
    generation: Option<u64>,
    next_tag: u64,
    wait_note: Option<WaitNote>,
    ledger: Ledger,
    ledger_events: Vec<LedgerEvent>,
    /// Contracts where a manual close took strategy lots out early. Exec does not
    /// reopen those lots: the strategies close them against it without an order,
    /// and only lots their targets newly add are traded. A signal that closes and
    /// opens again trades them, even if no quote came in between.
    manual_closes: BTreeMap<String, ManualClose>,
    /// Contracts of the last accepted target, built at admission so the quote
    /// path only looks them up.
    contracts: Vec<Contract>,
    index: HashMap<Venue, HashMap<Symbol, usize>>,
    commands: Commands,
}

struct Contract {
    venue: Venue,
    symbol: Symbol,
    market: Market,
    /// Name-sorted strategy targets.
    targets: Vec<(String, i64)>,
    net: i64,
    algo: Algo,
    /// Last reason noted in the trader log.
    wait: &'static str,
}

/// One strategy-ledger change with its replacement contract row. Encoded
/// compactly on the business loop; persist_manager renders it as the
/// `strategy_cross` / `strategy_fill_allocation` evidence Manager replays.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LedgerEvent {
    StrategyCross(StrategyCross),
    StrategyFillAllocation(FillAllocation),
}
/// Opposite strategy gaps (or the unallocated remainder) swapped at the mid.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyCross {
    pub source_id: String,
    pub batch_id: String,
    pub target_revision: i64,
    pub market: String,
    pub price: f64,
    pub quote_received_us: u64,
    pub transfers: Vec<Transfer>,
    pub ledger: Row,
}
/// One live factual fill split between strategies. Fills of other sessions'
/// orders, or without a target for the contract, go wholly to the remainder.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FillAllocation {
    pub source_id: Option<String>,
    pub batch_id: Option<String>,
    pub target_revision: Option<i64>,
    pub market: String,
    pub trade: TradeIdentity,
    pub lots: i64,
    pub price: f64,
    pub allocations: Row,
    pub ledger: Row,
}
impl LedgerEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::StrategyCross(_) => "strategy_cross",
            Self::StrategyFillAllocation(_) => "strategy_fill_allocation",
        }
    }
    pub fn market(&self) -> &str {
        match self {
            Self::StrategyCross(e) => &e.market,
            Self::StrategyFillAllocation(e) => &e.market,
        }
    }
    pub fn ledger(&self) -> &Row {
        match self {
            Self::StrategyCross(e) => &e.ledger,
            Self::StrategyFillAllocation(e) => &e.ledger,
        }
    }
    /// The evidence JSON object, `type` first like every native record.
    pub fn evidence(&self) -> serde_json::Result<serde_json::Value> {
        let body = match self {
            Self::StrategyCross(e) => serde_json::to_value(e)?,
            Self::StrategyFillAllocation(e) => serde_json::to_value(e)?,
        };
        let mut value = serde_json::Map::with_capacity(10);
        value.insert("type".into(), self.kind().into());
        if let serde_json::Value::Object(fields) = body {
            value.extend(fields);
        }
        Ok(serde_json::Value::Object(value))
    }
}

/// Latest per-contract reason a target quote did or did not produce an order action.
pub struct WaitNote {
    pub target: Arc<Target>,
    pub market: Market,
    pub reason: &'static str,
}

struct FixedScope {
    contracts: BTreeSet<String>,
    max_target_lots: i32,
    max_order_lots: i32,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct YidaSettings {
    pub source_id: String,
    max_target_lots: i32,
    max_order_lots: i32,
    quote_max_age_ms: u64,
    retry_interval_ms: u64,
    #[serde(default)]
    algorithm: ExecutionAlgorithm,
    #[serde(default)]
    chase: ChaseParameters,
}

impl YidaSettings {
    pub fn validate(&self, risk: &RiskLimits) -> Result<()> {
        ensure!(
            self.algorithm != ExecutionAlgorithm::CtakerSpreadFok,
            "ctaker_spread_fok requires CTP native spreads"
        );
        ensure!(
            self.max_target_lots > 0
                && risk
                    .max_position_lots_per_side
                    .is_some_and(|limit| self.max_target_lots <= limit)
                && self.max_order_lots > 0
                && risk
                    .max_order_lots
                    .is_some_and(|limit| self.max_order_lots <= limit),
            "Yida exec lot limits must be within account risk limits"
        );
        self.timing().validate(risk)
    }

    fn timing(&self) -> Settings {
        Settings {
            source_id: self.source_id.clone(),
            quote_max_age_ms: self.quote_max_age_ms,
            retry_interval_ms: self.retry_interval_ms,
            algorithm: self.algorithm,
            chase: self.chase,
            params_redis: None,
            native_spreads: false,
        }
    }
}
/// Strategy lots of one contract that were closed by hand.
#[derive(Default)]
struct ManualClose {
    /// Strategy lots the account lacks.
    missing: i64,
    /// Of those, the lots no signal has closed yet: not bought back.
    held: i64,
}
impl ManualClose {
    /// Follows the account and returns the signed lots to leave closed. Lots
    /// newly missing were closed by hand; lots no longer missing were settled.
    fn sync(&mut self, ledger: &Ledger, core: &crate::core::TradingCore, market: &str) -> i64 {
        let (Ok(venue), Ok(symbol)) = (venue_of(market), symbol_of(market)) else {
            return 0;
        };
        let lots = |side| core.position(venue, symbol, side).total();
        let signed = ledger.closed_early(market, lots(Side::Buy), lots(Side::Sell));
        let missing = signed.abs();
        self.held = (self.held + (missing - self.missing).max(0)).min(missing);
        self.missing = missing;
        signed.signum() * self.held
    }
}
impl Exec {
    pub fn new(config: &crate::config::Config) -> Result<Self> {
        let settings = config.exec.clone().context("exec not configured")?;
        settings.validate(&config.risk)?;
        Ok(Self::from_scope(settings, None))
    }

    #[cfg(feature = "yida-sdk")]
    pub(crate) fn with_scope<'a>(
        settings: YidaSettings,
        risk: &RiskLimits,
        contracts: impl IntoIterator<Item = (Venue, &'a str)>,
    ) -> Result<Self> {
        settings.validate(risk)?;
        let mut scope = BTreeSet::new();
        for (venue, symbol) in contracts {
            let market = format!("{}:{symbol}", venue.as_str());
            ensure!(scope.insert(market), "duplicate exec contract");
        }
        ensure!(
            (1..=cn_futures_target::MAX_CONTRACTS).contains(&scope.len()),
            "exec requires 1..128 explicit contracts"
        );
        Ok(Self::from_scope(
            settings.timing(),
            Some(FixedScope {
                contracts: scope,
                max_target_lots: settings.max_target_lots,
                max_order_lots: settings.max_order_lots,
            }),
        ))
    }

    fn from_scope(settings: Settings, fixed_scope: Option<FixedScope>) -> Self {
        Self {
            settings,
            fixed_scope,
            target: None,
            generation: None,
            next_tag: 0,
            wait_note: None,
            ledger: Ledger::default(),
            ledger_events: Vec::new(),
            manual_closes: BTreeMap::new(),
            contracts: Vec::new(),
            index: HashMap::new(),
            commands: Commands::new(),
        }
    }
    /// Durable attribution from persist_manager; missing rows are unallocated.
    pub fn restore_ledger(
        &mut self,
        rows: Vec<(String, cn_futures_target::ledger::Row)>,
    ) -> Result<()> {
        self.ledger = Ledger::from_rows(rows)?;
        Ok(())
    }
    /// After a complete venue recovery: strategy lots the account no longer
    /// holds were closed by hand, seen now or before a restart.
    pub fn on_recovered(&mut self, core: &crate::core::TradingCore) {
        for market in self.ledger.markets() {
            self.manual_closes.entry(market.to_owned()).or_default();
        }
        let ledger = &self.ledger;
        self.manual_closes.retain(|market, close| {
            close.sync(ledger, core, market);
            close.missing != 0
        });
    }
    /// Operator cutover: credits part of the unallocated account position to
    /// `strategy` at `price` (its cost), recorded like an internal cross.
    pub fn assign_position(
        &mut self,
        core: &crate::core::TradingCore,
        strategy: &str,
        market: &str,
        lots: i64,
        price: f64,
        now_us: u64,
    ) -> Result<()> {
        ensure!(
            core.is_ready(),
            "position assignment requires a recovered account"
        );
        ensure!(
            price.is_finite() && price > 0.0,
            "position assignment needs a positive price"
        );
        let venue = venue_of(market)?;
        let symbol = symbol_of(market)?;
        let account_net = core.position(venue, symbol, Side::Buy).total()
            - core.position(venue, symbol, Side::Sell).total();
        let transfer = self.ledger.assign(market, strategy, lots, account_net)?;
        self.ledger_events
            .push(LedgerEvent::StrategyCross(StrategyCross {
                source_id: self.settings.source_id.clone(),
                batch_id: "assign_position".into(),
                target_revision: 0,
                market: market.to_owned(),
                price,
                quote_received_us: now_us,
                transfers: vec![transfer],
                ledger: self.ledger.row(market),
            }));
        Ok(())
    }
    /// Whether any strategy still holds attribution on this contract.
    pub fn attributes(&self, market: &str) -> bool {
        !self.ledger.row(market).is_empty()
    }
    pub fn take_ledger_events(&mut self) -> Vec<LedgerEvent> {
        std::mem::take(&mut self.ledger_events)
    }
    /// Attributes a newly applied live factual fill. Fills of other sessions'
    /// orders, or without an accepted target, stay in the unallocated remainder.
    pub fn on_fill(&mut self, fill: &Fill, own_order: bool) {
        let lots = i64::from(fill.lots)
            * if fill.identity.side == Side::Buy {
                1
            } else {
                -1
            };
        let contract = self.contract(fill.identity.venue, &fill.identity.symbol);
        if let (true, Some(index)) = (own_order, contract) {
            self.contracts[index].algo.on_fill();
        }
        let attributed = self
            .target
            .as_ref()
            .filter(|_| own_order)
            .zip(contract.map(|i| &self.contracts[i]));
        let (market, allocations, target) = match attributed {
            Some((target, contract)) => (
                contract.market.to_string(),
                self.ledger
                    .allocate_fill(&contract.market, &contract.targets, lots),
                Some(target),
            ),
            None => (
                format!("{}:{}", fill.identity.venue.as_str(), fill.identity.symbol),
                Row::from([(UNALLOCATED.to_owned(), lots)]),
                None,
            ),
        };
        if !own_order
            && fill.offset != Offset::Open
            && self.ledger.allocated(&market).signum() == -lots.signum()
        {
            self.manual_closes.entry(market.clone()).or_default();
        }
        self.ledger_events
            .push(LedgerEvent::StrategyFillAllocation(FillAllocation {
                source_id: target.map(|t| t.source_id.clone()),
                batch_id: target.map(|t| t.batch_id.clone()),
                target_revision: target.map(|t| t.target_revision),
                ledger: self.ledger.row(&market),
                market,
                trade: fill.identity,
                lots,
                price: fill.price,
                allocations,
            }));
    }
    /// One of this process's orders was rejected by the counter or venue.
    pub fn on_rejected(&mut self, venue: Venue, symbol: &str, now_us: u64) {
        if let Some(index) = self.contract(venue, symbol) {
            self.contracts[index].algo.on_rejected(now_us);
        }
    }
    fn contract(&self, venue: Venue, symbol: &str) -> Option<usize> {
        self.index.get(&venue)?.get(symbol).copied()
    }
    pub fn accept(&mut self, target: Target, context: StrategyContext<'_>) -> Result<Arc<Target>> {
        ensure!(
            context.can_trade && context.core.is_ready() && self.generation.is_some(),
            "exec target admission requires recovered account and ready MD"
        );
        let contracts = validate_target(
            &self.settings,
            &target,
            context.core,
            self.fixed_scope.is_some(),
        )?;
        if let Some(scope) = &self.fixed_scope {
            // Manager lists only active contracts; a subscribed contract the
            // plan omits is flattened at an implicit zero like any other.
            ensure!(
                target
                    .markets()
                    .all(|market| scope.contracts.contains(market)),
                "exec target names a contract outside the subscribed native scope"
            );
            ensure!(
                target
                    .markets()
                    .all(|market| target.net(market).abs() <= i64::from(scope.max_target_lots)),
                "Yida exec target exceeds account lot limit"
            );
        }
        // A contract whose rules or quotes are still pending waits on its own
        // (`contract_rule_missing`); it never holds back the rest of the target.
        if let Some(last) = &self.target {
            if target == **last {
                return Ok(last.clone());
            }
            ensure!(
                target.target_revision > last.target_revision && target.batch_id != last.batch_id,
                "exec rejects old or conflicting target batches"
            );
        }
        for (market, close) in &mut self.manual_closes {
            close.sync(&self.ledger, context.core, market);
            let given_up = self
                .ledger
                .given_up(market, &target.strategy_targets(market));
            close.held = close.held.min((close.missing - given_up).max(0));
        }
        // Like crypto targets, a new target replaces the old one at any time; an
        // in-flight FAK's late fills are attributed against the new strategy gaps.
        // Held contracts the target omits are flattened (see `refresh_scope`).
        let mut previous: HashMap<Market, (Algo, i64)> = self
            .contracts
            .drain(..)
            .map(|contract| (contract.market, (contract.algo, contract.net)))
            .collect();
        let mut index: HashMap<Venue, HashMap<Symbol, usize>> = HashMap::new();
        for (venue, symbol, _) in contracts {
            let symbol = Symbol::new(symbol)?;
            let market = Market::format(format_args!("{}:{symbol}", venue.as_str()))?;
            let net = target.net(&market);
            // Only a changed net target restarts the contract; an unchanged
            // one keeps its retry and rejection backoff across batches.
            let algo = match previous.remove(&market) {
                Some((algo, old)) if old == net => algo,
                kept => {
                    let mut algo = kept.map(|(algo, _)| algo).unwrap_or_else(|| {
                        Algo::new(
                            &self.settings.algo(),
                            self.settings.retry_interval_ms * 1000,
                        )
                    });
                    algo.on_target();
                    algo
                }
            };
            index
                .entry(venue)
                .or_default()
                .insert(symbol, self.contracts.len());
            self.contracts.push(Contract {
                venue,
                symbol,
                targets: target.strategy_targets(&market),
                net,
                market,
                algo,
                wait: "",
            });
        }
        self.index = index;
        let target = Arc::new(target);
        self.target = Some(target.clone());
        self.add_implicit(context.core, previous);
        Ok(target)
    }

    /// Contracts outside `target` that Exec must still work: a nonzero account
    /// net, a working order or a named strategy's attribution. Their implicit
    /// target is zero, like crypto `SYSTEM_POSITION_CLOSE`: residual and
    /// retired-strategy holdings are closed and attributed like any other fill.
    pub fn implicit_contracts(
        &self,
        target: &Target,
        core: &crate::core::TradingCore,
    ) -> Vec<(Venue, Symbol)> {
        let held = core.active_contracts();
        let attributed = self.ledger.markets().filter_map(|market| {
            Some((
                venue_of(market).ok()?,
                Symbol::new(symbol_of(market).ok()?).ok()?,
            ))
        });
        let mut found: Vec<(Venue, Symbol)> = Vec::new();
        for (venue, symbol) in held.chain(attributed) {
            if !found.contains(&(venue, symbol))
                && !target.contains(&format!("{}:{symbol}", venue.as_str()))
            {
                found.push((venue, symbol));
            }
        }
        found
    }

    /// Adds every implicit zero-target contract of the standing target that is
    /// not tracked yet. Runs at admission and once a second, never per quote;
    /// a contract leaves only when a newer target is admitted and it is flat.
    pub fn refresh_scope(&mut self, core: &crate::core::TradingCore) {
        self.add_implicit(core, HashMap::new());
    }

    /// `previous` keeps the algorithm (and its reject backoff) of contracts the
    /// newly admitted target dropped.
    fn add_implicit(
        &mut self,
        core: &crate::core::TradingCore,
        mut previous: HashMap<Market, (Algo, i64)>,
    ) {
        let Some(target) = self.target.clone() else {
            return;
        };
        for (venue, symbol) in self.implicit_contracts(&target, core) {
            if self.contract(venue, &symbol).is_some() {
                continue;
            }
            let Ok(market) = Market::format(format_args!("{}:{symbol}", venue.as_str())) else {
                continue;
            };
            let algo = match previous.remove(&market) {
                Some((algo, 0)) => algo,
                kept => {
                    let mut algo = kept.map(|(algo, _)| algo).unwrap_or_else(|| {
                        Algo::new(
                            &self.settings.algo(),
                            self.settings.retry_interval_ms * 1000,
                        )
                    });
                    algo.on_target();
                    algo
                }
            };
            self.index
                .entry(venue)
                .or_default()
                .insert(symbol, self.contracts.len());
            self.contracts.push(Contract {
                venue,
                symbol,
                targets: Vec::new(),
                net: 0,
                market,
                algo,
                wait: "",
            });
        }
    }
    fn decide(
        &mut self,
        tick: &TickRecord,
        spread_leg: bool,
        context: StrategyContext<'_>,
        actions: &mut Actions,
        now_us: u64,
    ) -> Result<()> {
        self.on_quote(
            Quote {
                spread_leg,
                venue: tick.venue,
                symbol: super::text_ref(&tick.symbol)?,
                trading_day: super::text_ref(&tick.trading_day)?,
                generation: tick.connection_generation,
                received_us: tick.received_us,
                bid: tick.bid[0],
                ask: tick.ask[0],
                bid_lots: tick.bid_volume[0],
                ask_lots: tick.ask_volume[0],
                lower_limit: tick.lower_limit,
                upper_limit: tick.upper_limit,
            },
            context,
            actions,
            now_us,
        )
    }

    pub(crate) fn on_quote(
        &mut self,
        quote: Quote<'_>,
        context: StrategyContext<'_>,
        actions: &mut Actions,
        now_us: u64,
    ) -> Result<()> {
        let contract = self
            .target
            .as_ref()
            .and_then(|_| self.contract(quote.venue, quote.symbol));
        let reason = self.decide_quote(&quote, contract, context, actions, now_us)?;
        // The callback gate flips with every queued venue/MD event; blocked
        // actions are logged at dispatch, so only stable reasons are noted here.
        if let (Some(index), Some(target)) = (contract, &self.target) {
            let contract = &mut self.contracts[index];
            if reason != WAIT_GATE_CLOSED && contract.wait != reason {
                contract.wait = reason;
                self.wait_note = Some(WaitNote {
                    target: target.clone(),
                    market: contract.market,
                    reason,
                });
            }
        }
        Ok(())
    }

    pub fn take_wait_note(&mut self) -> Option<WaitNote> {
        self.wait_note.take()
    }

    fn decide_quote(
        &mut self,
        quote: &Quote<'_>,
        contract: Option<usize>,
        context: StrategyContext<'_>,
        actions: &mut Actions,
        now_us: u64,
    ) -> Result<&'static str> {
        let Some(target) = &self.target else {
            return Ok("no_target");
        };
        let blocked = if !context.can_trade {
            Some(WAIT_GATE_CLOSED)
        } else if !context.core.is_ready() {
            Some("account_not_ready")
        } else if self.generation != Some(quote.generation) {
            Some("quote_generation_mismatch")
        } else if quote.received_us > now_us {
            Some("quote_from_future")
        } else if now_us - quote.received_us > self.settings.quote_max_age_ms * 1000 {
            Some("quote_stale")
        } else if quote.trading_day != context.core.trading_day() {
            Some("quote_trading_day_mismatch")
        } else {
            None
        };
        if let Some(reason) = blocked {
            return Ok(reason);
        }
        let Some(index) = contract else {
            return Ok("contract_not_in_target");
        };
        let contract = &mut self.contracts[index];
        let (venue, symbol) = (contract.venue, quote.symbol);
        let long = context.core.position(venue, symbol, Side::Buy);
        let short = context.core.position(venue, symbol, Side::Sell);
        let account_net = long.total() - short.total();
        if !book_valid(quote) {
            return Ok("quote_book_invalid");
        }
        if self
            .ledger
            .needs_cross(&contract.market, &contract.targets, account_net)
        {
            let transfers = self
                .ledger
                .cross(&contract.market, &contract.targets, account_net);
            self.ledger_events
                .push(LedgerEvent::StrategyCross(StrategyCross {
                    source_id: target.source_id.clone(),
                    batch_id: target.batch_id.clone(),
                    target_revision: target.target_revision,
                    market: contract.market.to_string(),
                    price: quote.bid / 2.0 + quote.ask / 2.0,
                    quote_received_us: quote.received_us,
                    transfers,
                    ledger: self.ledger.row(&contract.market),
                }));
        }
        // Lots closed by hand count as still held until their strategies close
        // them; the cross above has just taken out those that did.
        let mut closed_early = 0;
        if let Some(close) = self.manual_closes.get_mut(contract.market.as_str()) {
            closed_early = close.sync(&self.ledger, context.core, &contract.market);
            if close.missing == 0 {
                self.manual_closes.remove(contract.market.as_str());
            }
        }
        let Some(rule) = context.core.instrument(venue, symbol) else {
            return Ok("contract_rule_missing");
        };
        if !rule.active {
            return Ok("contract_inactive");
        }
        let (Some(bid_ticks), Some(ask_ticks)) = (
            ticks(quote.bid, rule.price_tick),
            ticks(quote.ask, rule.price_tick),
        ) else {
            return Ok("price_tick_invalid");
        };
        let (cross_buy_ticks, cross_sell_ticks) = match super::exec_params::cross_ticks() {
            0 => (ask_ticks, bid_ticks),
            cross => {
                // book_valid already holds lower_limit <= bid <= ask <= upper_limit.
                let (Some(lower), Some(upper)) = (
                    ticks(quote.lower_limit, rule.price_tick),
                    ticks(quote.upper_limit, rule.price_tick),
                ) else {
                    return Ok("price_limit_invalid");
                };
                let cross = i64::from(cross);
                (
                    (ask_ticks + cross).min(upper),
                    (bid_ticks - cross).max(lower),
                )
            }
        };
        let delta = contract.net - account_net - closed_early;
        let side = if delta > 0 { Side::Buy } else { Side::Sell };
        let opposite = if side == Side::Buy { &short } else { &long };
        let (offset, available) = if opposite.total() > 0 {
            (Offset::Close, opposite.total() - opposite.frozen())
        } else {
            (Offset::Open, delta.abs())
        };
        let mut tradable = delta.abs().min(available).min(i64::from(rule.max_lots));
        if let Some(scope) = &self.fixed_scope {
            tradable = tradable.min(i64::from(scope.max_order_lots));
        }
        if tradable < i64::from(rule.min_lots) {
            tradable = 0;
        }
        let live: LiveOrders = context
            .core
            .working_orders(venue, symbol)
            .map(|order| LiveOrder {
                key: *order.key,
                side: order.request.side,
                price_ticks: order.request.price_ticks,
                remaining: order.remaining(),
                time_in_force: order.request.time_in_force,
                terminal: order.status.terminal(),
                cancel_pending: order.cancel_pending,
                owned: order.owned,
            })
            .collect();
        self.commands.clear();
        let reason = contract.algo.step(
            &Step {
                spread_venue: quote.spread_leg.then_some(venue),
                delta,
                tradable,
                bid_ticks,
                ask_ticks,
                cross_buy_ticks,
                cross_sell_ticks,
                live: &live,
                now_us,
            },
            &mut self.commands,
        );
        let reason = if closed_early != 0 && delta == 0 {
            "manual_close_held"
        } else {
            reason
        };
        for command in self.commands.iter().take(actions.remaining()) {
            let tag = self
                .next_tag
                .checked_add(1)
                .context("exec action tag exhausted")?;
            actions.push(match *command {
                Command::Place {
                    side,
                    lots,
                    price_ticks,
                    time_in_force,
                } => Action::SubmitExec {
                    tag,
                    target: target.clone(),
                    intent: Intent {
                        venue,
                        symbol: contract.symbol,
                        side,
                        offset,
                        lots: i32::try_from(lots)?,
                        price_type: PriceType::Limit,
                        price_ticks,
                        time_in_force,
                        execution_route: None,
                    },
                },
                Command::Cancel(key) => Action::Cancel { tag, key },
            })?;
            self.next_tag = tag;
        }
        Ok(reason)
    }
}

/// Exact tick count of a validated book price.
fn ticks(price: f64, tick: f64) -> Option<i64> {
    let ticks = (price / tick).round();
    (ticks.is_finite()
        && ticks > 0.0
        && ticks <= 9_007_199_254_740_991.0
        && (ticks * tick - price).abs() <= tick * 1e-6)
        .then_some(ticks as i64)
}

const WAIT_GATE_CLOSED: &str = "execution_gate_closed";

fn book_valid(quote: &Quote<'_>) -> bool {
    let (bid, ask) = (quote.bid, quote.ask);
    [bid, ask, quote.lower_limit, quote.upper_limit]
        .iter()
        .all(|p| p.is_finite() && *p > 0.0)
        && ask >= bid
        && quote.lower_limit <= bid
        && ask <= quote.upper_limit
        && quote.bid_lots > 0
        && quote.ask_lots > 0
}

pub(crate) struct Quote<'a> {
    pub spread_leg: bool,
    pub venue: Venue,
    pub symbol: &'a str,
    pub trading_day: &'a str,
    pub generation: u64,
    pub received_us: u64,
    pub bid: f64,
    pub ask: f64,
    pub bid_lots: i32,
    pub ask_lots: i32,
    pub lower_limit: f64,
    pub upper_limit: f64,
}
impl Strategy for Exec {
    fn on_tick(
        &mut self,
        tick: &TickRecord,
        spread_leg: bool,
        context: StrategyContext<'_>,
        actions: &mut Actions,
    ) -> Result<()> {
        self.decide(
            tick,
            spread_leg,
            context,
            actions,
            crate::persistence::now_us(),
        )
    }
    fn on_target(&mut self, target: Target, context: StrategyContext<'_>) -> Result<Arc<Target>> {
        self.accept(target, context)
    }
    /// The target stands across MD reconnects; quotes of another generation
    /// are ignored until the feed is ready again.
    fn on_market_state(&mut self, ready: bool, generation: u64) -> Result<()> {
        self.generation = ready.then_some(generation);
        Ok(())
    }
    fn take_wait_note(&mut self) -> Option<WaitNote> {
        Exec::take_wait_note(self)
    }
    fn ctaker_leg(&self, venue: Venue, symbol: &str, now_us: u64) -> Option<(i64, bool)> {
        let contract = &self.contracts[self.contract(venue, symbol)?];
        if self.manual_closes.contains_key(contract.market.as_str()) {
            return None;
        }
        Some((contract.net, contract.algo.ctaker_ready(now_us)))
    }
    fn standing_target(&self) -> Option<Arc<Target>> {
        self.target.clone()
    }
    fn restore_ledger(
        &mut self,
        rows: Vec<(String, cn_futures_target::ledger::Row)>,
    ) -> Result<()> {
        Exec::restore_ledger(self, rows)
    }
    fn on_recovered(&mut self, core: &crate::core::TradingCore) {
        Exec::on_recovered(self, core)
    }
    fn on_fill(&mut self, fill: &Fill, own_order: bool) {
        Exec::on_fill(self, fill, own_order)
    }
    fn on_rejected(&mut self, venue: Venue, symbol: &str, now_us: u64) {
        Exec::on_rejected(self, venue, symbol, now_us)
    }
    fn take_ledger_events(&mut self) -> Vec<LedgerEvent> {
        Exec::take_ledger_events(self)
    }
    fn attributes(&self, market: &str) -> bool {
        Exec::attributes(self, market)
    }
    fn implicit_contracts(
        &self,
        target: &Target,
        core: &crate::core::TradingCore,
    ) -> Vec<(Venue, Symbol)> {
        Exec::implicit_contracts(self, target, core)
    }
    fn refresh_scope(&mut self, core: &crate::core::TradingCore) {
        Exec::refresh_scope(self, core)
    }
    fn assign_position(
        &mut self,
        core: &crate::core::TradingCore,
        strategy: &str,
        market: &str,
        lots: i64,
        price: f64,
        now_us: u64,
    ) -> Result<()> {
        Exec::assign_position(self, core, strategy, market, lots, price, now_us)
    }
}

#[cfg(test)]
mod tests;
