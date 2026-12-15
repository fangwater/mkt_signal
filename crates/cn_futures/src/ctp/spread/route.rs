use super::*;
use crate::core::{SingleLoop, TradingCore};
use crate::ctp::market_data::TickRecord;
use crate::ctp::strategy::{Action, Strategy};
use crate::persist::PersistChannel;
use std::sync::Arc;

#[derive(Default)]
pub(crate) struct Router {
    quotes: HashMap<(Venue, Symbol), (TickRecord, u64)>,
    epoch: Option<(i64, u64, Day)>,
}

pub(crate) struct Pair {
    pub rule: Rule,
    pub other: TickRecord,
    pub sequence: u64,
}

fn gap(core: &TradingCore, venue: Venue, net: i64, symbol: Symbol) -> i64 {
    net - core.position(venue, &symbol, Side::Buy).total()
        + core.position(venue, &symbol, Side::Sell).total()
}

impl Router {
    /// Return false to wait, true for ordinary execution or a paired decision.
    /// Never retain an order intent. Both algorithms run against current state.
    pub fn select(
        &mut self,
        tick: &TickRecord,
        sequence: u64,
        session: &mut super::super::session::Session,
        core: &TradingCore,
        strategy: &impl Strategy,
        now: u64,
    ) -> Result<(bool, Option<Pair>)> {
        let venue = tick.venue;
        let Some(age) = session.spread_age_us(venue) else {
            return Ok((true, None));
        };
        let symbol: Symbol = text(&tick.symbol)?;
        if session.spread_catalogue_pending() || session.spread_orders.busy(venue, symbol, core)? {
            return Ok((false, None));
        }
        let Some(routes) = session.spreads.by_leg.get(&(venue, symbol)) else {
            return Ok((true, None));
        };
        let Some((net, ready)) = strategy.ctaker_leg(venue, &symbol, now) else {
            return Ok((true, None));
        };
        let target = strategy
            .standing_target()
            .context("missing ctaker target")?;
        let epoch = (
            target.target_revision,
            tick.connection_generation,
            core.trading_day(),
        );
        if self.epoch != Some(epoch) {
            self.epoch = Some(epoch);
            self.quotes.clear();
        }
        if tick.received_us > now
            || now - tick.received_us > age
            || super::super::text_ref(&tick.trading_day)? != core.trading_day()
        {
            return Ok((false, None));
        }
        self.quotes.insert((venue, symbol), (*tick, sequence));
        let delta = gap(core, venue, net, symbol);
        if delta == 0 || core.working_orders(venue, &symbol).next().is_some() {
            return Ok((true, None));
        }
        let mut wait = false;
        for name in routes {
            let rule = session
                .spreads
                .rules
                .get(&(venue, *name))
                .context("missing CTP spread rule")?;
            let other = rule.legs[usize::from(rule.legs[0] == symbol)];
            let Some((peer_net, peer_ready)) = strategy.ctaker_leg(venue, &other, now) else {
                continue;
            };
            let peer_gap = gap(core, venue, peer_net, other);
            if delta.signum() != -peer_gap.signum()
                || delta.abs().min(peer_gap.abs()) < i64::from(rule.min)
            {
                continue;
            }
            if rule.verified != [true, true] {
                wait |= rule
                    .legs
                    .iter()
                    .any(|leg| session.spread_pending(venue, *leg));
                continue;
            }
            wait = true;
            if !ready
                || !peer_ready
                || session.spread_orders.busy(venue, other, core)?
                || core.working_orders(venue, &other).next().is_some()
                || !rule.legs.iter().all(|leg| {
                    core.instrument(venue, leg).is_some_and(|r| r.active)
                        && core.trading_status(venue, leg)
                })
            {
                continue;
            }
            let Some(&(peer, seq)) = self.quotes.get(&(venue, other)) else {
                continue;
            };
            if peer.received_us <= now && now - peer.received_us <= age {
                return Ok((
                    true,
                    Some(Pair {
                        rule: *rule,
                        other: peer,
                        sequence: seq,
                    }),
                ));
            }
        }
        Ok((!wait, None))
    }
}

impl Orders {
    pub fn apply(
        &mut self,
        core: &mut TradingCore,
        order: &OrderUpdate,
        event: &HotEvent,
    ) -> Result<()> {
        if let Some(children) = self.project(*order, event)? {
            if order.status.terminal() {
                ensure!(
                    children.iter().all(|row| core
                        .order(&row.key)
                        .is_some_and(|o| o.filled.max(o.reported_filled) <= row.traded)),
                    "CTP spread terminal quantity conflicts with known fills"
                );
            }
            for row in children {
                core.on_order(&row)?;
            }
            Ok(())
        } else {
            core.on_order(order)
        }
    }

    fn busy(&mut self, venue: Venue, symbol: Symbol, core: &TradingCore) -> Result<bool> {
        let Some(&key) = self.locked.get(&(venue, symbol)) else {
            return Ok(false);
        };
        let first = core.order(&key).context("missing first CTP spread leg")?;
        let second = core
            .order(&second_key(key)?)
            .context("missing second CTP spread leg")?;
        if [&first, &second]
            .iter()
            .any(|o| !o.status.terminal() || o.remaining() != 0 || o.reported_filled != o.filled)
        {
            return Ok(true);
        }
        ensure!(first.filled == second.filled, "unequal CTP spread fills");
        let (parent, _) = self
            .parents
            .get(&key)
            .context("missing locked CTP spread parent")?;
        self.local.remove(&(venue, key.order_ref));
        for leg in parent.legs {
            self.locked.remove(&(venue, leg));
        }
        Ok(false)
    }

    pub fn keys(&self, key: OrderKey) -> Result<smallvec::SmallVec<[OrderKey; 2]>> {
        let mut keys = smallvec::smallvec![key];
        if self.parents.contains_key(&key) {
            keys.push(second_key(key)?);
        }
        Ok(keys)
    }

    pub fn reject(&self, key: OrderKey, core: &mut TradingCore) -> Result<()> {
        for k in self.keys(key)? {
            core.reject(&k)?;
        }
        Ok(())
    }

    /// Prepare both physical reservations before making exactly one native call.
    fn prepare(
        &mut self,
        core: &mut TradingCore,
        rule: Rule,
        mut legs: [Intent; 2],
    ) -> Result<Submission> {
        if legs[0].symbol == rule.legs[1] {
            legs.swap(0, 1)
        }
        ensure!(
            rule.verified == [true, true] && legs[0].side != legs[1].side,
            "spread requires verified opposite legs"
        );
        let time_in_force = legs[0].time_in_force;
        ensure!(
            time_in_force == legs[1].time_in_force && supports_tif(rule.venue, time_in_force),
            "spread requires matching supported IOC instructions"
        );
        let lots = legs[0].lots.min(legs[1].lots).min(rule.max);
        ensure!(lots >= rule.min, "spread below minimum");
        let mut prices = [0.0; 2];
        for (i, intent) in legs.iter_mut().enumerate() {
            ensure!(
                intent.venue == rule.venue
                    && intent.symbol == rule.legs[i]
                    && intent.price_type == PriceType::Limit
                    && matches!(intent.offset, Offset::Open | Offset::Close)
                    && intent.execution_route.is_none()
                    && !self.busy(intent.venue, intent.symbol, core)?
                    && core
                        .working_orders(intent.venue, &intent.symbol)
                        .next()
                        .is_none(),
                "invalid or busy spread leg"
            );
            let instrument = core
                .instrument(intent.venue, &intent.symbol)
                .context("missing spread leg rule")?;
            prices[i] = intent.price_ticks as f64 * instrument.price_tick;
            intent.lots = lots;
            // A spread can specify only one inventory date per leg. FAK can
            // work the residual after reconciliation. plan rejects split FOK.
            *intent = *core
                .plan(*intent)?
                .first()
                .context("empty spread leg plan")?;
        }
        let lots = legs[0].lots.min(legs[1].lots);
        ensure!(lots >= rule.min, "dated spread below minimum");
        for intent in &mut legs {
            intent.lots = lots;
        }
        // Signed leg 1 minus leg 2. Never round through the joint price cap.
        let raw = (prices[0] - prices[1]) / rule.tick;
        ensure!(
            raw.is_finite() && raw.abs() < 9_007_199_254_740_991.0,
            "spread price overflow"
        );
        let ticks = if (raw - raw.round()).abs() < 1e-7 {
            raw.round()
        } else if legs[0].side == Side::Buy {
            raw.floor()
        } else {
            raw.ceil()
        };
        let price = ticks * rule.tick;
        ensure!(price.is_finite(), "spread limit overflow");
        let first = core.prepare(legs[0])?;
        let second = match second_key(first.key).and_then(|k| core.prepare_leg(legs[1], Some(k))) {
            Ok(child) => child,
            Err(error) => {
                core.reject(&first.key)?;
                return Err(error);
            }
        };
        let parent = Parent {
            venue: rule.venue,
            time_in_force,
            key: first.key,
            symbol: rule.symbol,
            legs: rule.legs,
            side: legs[0].side,
            offsets: [legs[0].offset, legs[1].offset],
            lots,
        };
        if let Err(error) = self.register(parent, NativeId::default()) {
            core.reject(&first.key)?;
            core.reject(&second.key)?;
            return Err(error);
        }
        self.local
            .insert((rule.venue, first.key.order_ref), first.key);
        for leg in rule.legs {
            self.locked.insert((rule.venue, leg), first.key);
        }
        let order = PreparedOrder {
            intent: Intent {
                symbol: rule.symbol,
                price_ticks: ticks as i64,
                ..legs[0]
            },
            limit_price: price,
            ..first
        };
        Ok(Submission {
            order,
            children: [first, second],
        })
    }
}

struct Submission {
    order: PreparedOrder,
    children: [PreparedOrder; 2],
}

pub(crate) fn dispatch<T: Trader>(
    runtime: &mut SingleLoop<T>,
    orders: &mut Orders,
    journal: &PersistChannel,
    rule: Rule,
    actions: [Action; 2],
    send: impl FnOnce(&mut T, &PreparedOrder, Offset) -> Result<i32>,
) -> Result<()> {
    let [Action::SubmitExec {
        intent: a,
        target,
        tag,
    }, Action::SubmitExec {
        intent: b,
        target: peer,
        tag: other,
    }] = actions
    else {
        anyhow::bail!("spread requires two execution actions");
    };
    ensure!(
        runtime.execute && runtime.core.is_ready() && Arc::ptr_eq(&target, &peer),
        "spread gate or target changed"
    );
    let submission = match orders.prepare(&mut runtime.core, rule, [a, b]) {
        Ok(v) => v,
        Err(err) => {
            return journal.record(
                serde_json::json!({"type":"spread_risk_rejected","symbol":rule.symbol,
                    "tags":[tag,other],"error":err.to_string()}),
                true,
            );
        }
    };
    let order = &submission.order;
    let sent = send(
        &mut runtime.trader,
        order,
        submission.children[1].intent.offset,
    );
    let outcome = match sent {
        Ok(0) => "submitted_locally",
        Ok(_) => {
            orders.reject(order.key, &mut runtime.core)?;
            "rejected_locally"
        }
        Err(_) => {
            // An unknown outcome cannot release either leg for single-leg execution.
            for child in &submission.children {
                runtime.core.mark_unconfirmed(
                    &child.key,
                    crate::core::Unconfirmed::Insert,
                    std::time::Instant::now(),
                );
            }
            "uncertain"
        }
    };
    for child in &submission.children {
        journal.prepared(runtime.core.trading_day(), child, Some(&target))?;
    }
    journal.orders(&runtime.core, &orders.keys(order.key)?)?;
    journal.record(
        serde_json::json!({"type":"ctp_spread_submit","tags":[tag,other],"batch_id":target.batch_id,
        "target_revision":target.target_revision,"order":order,"legs":submission.children,
        "outcome":outcome,"local_code":sent.as_ref().ok(),"error":sent.as_ref().err().map(ToString::to_string)}),
        true,
    )
}

#[cfg(test)]
mod tests;
