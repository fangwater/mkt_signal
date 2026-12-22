//! ETF targets reached by creation and redemption instead of trading.
//!
//! For a creation the missing basket stocks are added to the strategy's
//! targets, so the ordinary lanes buy them; a redemption lowers the targets by
//! what it will deliver. The plan follows from targets and holdings alone, so
//! a restart continues it.

use super::*;
use crate::strategy::batch_exec_strategy::lot_exec::LOG_INTERVAL_US;
use cn_equity::emt::etf::Replace;

#[derive(Default)]
pub(super) struct Conversions {
    /// ETFs by strategy.
    pub(super) wanted: BTreeMap<String, Vec<Key>>,
    /// Our orders that may still move shares.
    open: BTreeMap<u32, (String, Key)>,
    /// Who sent an order, for its fills.
    owners: BTreeMap<u32, String>,
    backoff: BTreeMap<(String, Key), Backoff>,
    /// Last reason to wait, and when it was logged.
    pub(super) logged: BTreeMap<(String, Key), (String, i64)>,
}

fn adjust(exec: &mut Exec, key: Key, strategy: &str, shares: i64) {
    if let Some(lane) = exec.contracts.get_mut(&name(key)) {
        // Makes the strategy an owner here, also without a target of its own.
        lane.targets.entry(strategy.to_owned()).or_default();
        *lane.adjustments.entry(strategy.to_owned()).or_default() += shares;
    }
}
/// Target without adjustments, and holding.
fn standing(exec: &Exec, key: Key, strategy: &str) -> (i64, i64) {
    exec.contracts.get(&name(key)).map_or((0, 0), |lane| {
        let get = |row: &BTreeMap<String, i64>| row.get(strategy).copied().unwrap_or(0);
        (get(&lane.targets), get(lane.ledger.positions()))
    })
}

/// ETFs with a live creation or redemption.
fn converting(desk: &Desk) -> impl Iterator<Item = Key> + '_ {
    let orders = desk.account().live_orders();
    let orders = orders.filter(|(order, ..)| !secondary(order));
    orders.map(|(order, ..)| (order.market, order.symbol))
}
/// Gives a strategy the unowned part of what it is missing, such as the result
/// of a conversion that ended while this process was down. Ordinary lanes do
/// the same by crossing.
fn adopt(exec: &mut Exec, etf: Key, strategy: &str) {
    let (target, holding) = standing(exec, etf, strategy);
    let Some(lane) = exec.contracts.get_mut(&name(etf)) else {
        return;
    };
    let unowned = lane.ledger.positions().get(UNALLOCATED).copied();
    let (gap, unowned) = (target - holding, unowned.unwrap_or(0));
    if gap.signum() != unowned.signum() || lane.position.net.is_none() || lane.ledger_fault {
        return;
    }
    let shares = gap.signum() * gap.abs().min(unowned.abs());
    let changes = [
        (UNALLOCATED.to_owned(), -shares),
        (strategy.to_owned(), shares),
    ];
    if shares != 0 && lane.ledger.apply(&changes).is_ok() {
        info!(
            "EMT unowned shares assigned strategy={strategy} etf={} shares={shares}",
            name(etf)
        );
        exec.generation += 1;
    }
}

impl Conversions {
    pub(super) fn owner(&self, client_ref: u32) -> Option<&str> {
        self.owners.get(&client_ref).map(String::as_str)
    }
    fn failed(&mut self, client_ref: u32, now: i64) {
        if let Some((strategy, etf)) = self.open.get(&client_ref) {
            let key = (strategy.clone(), *etf);
            self.backoff.entry(key).or_default().reject(now);
        }
    }
    pub(super) fn refused(&mut self, client_ref: u32, now: i64) {
        self.failed(client_ref, now);
        self.open.remove(&client_ref);
    }
    pub(super) fn on_order(&mut self, client_ref: u32, status: i32, now: i64) {
        match status {
            ALL_TRADED => {
                if let Some(key) = self.open.get(&client_ref) {
                    self.backoff.remove(key);
                }
            }
            PART_CANCELED | CANCELED | REJECTED => self.failed(client_ref, now),
            _ => {}
        }
    }
    /// Securities that a live conversion moves, also one of an earlier run;
    /// nothing else trades them.
    pub(super) fn held(&self, desk: &Desk) -> HashSet<Key> {
        let mut held = HashSet::new();
        for etf in converting(desk) {
            held.insert(etf);
            let components = desk.basket(etf).map_or(&[][..], |b| b.components());
            for c in components.iter().filter(|c| c.replace != Replace::Must) {
                if let (Some(market), Ok(symbol)) = (c.market, parse_symbol(&c.ticker)) {
                    held.insert((market, symbol));
                }
            }
        }
        held
    }
    /// Adjusts the targets of this round and sends what is ready.
    pub(super) fn drive(&mut self, exec: &mut Exec, port: &mut Port, now: i64) {
        for lane in exec.contracts.values_mut() {
            lane.adjustments.clear();
        }
        let live = |client_ref| {
            let mut orders = port.desk.account().live_orders();
            orders.any(|(order, ..)| order.client_ref == client_ref)
        };
        self.open.retain(|&client_ref, _| live(client_ref));
        for (strategy, etfs) in &self.wanted {
            for &etf in etfs {
                let id = (strategy.clone(), etf);
                adopt(exec, etf, strategy);
                let (target, holding) = standing(exec, etf, strategy);
                // Never traded, not even the part below one unit.
                adjust(exec, etf, strategy, holding - target);
                if target == holding || converting(&port.desk).any(|other| other == etf) {
                    continue;
                }
                let result = prepare(exec, &port.desk, strategy, etf, target - holding);
                let waiting = self.backoff.get(&id).is_some_and(|b| now < b.until);
                let reason = match result {
                    Ok(Some(_)) if waiting || !port.desk.ready() || !plan::trading(now) => continue,
                    Ok(Some(units)) => {
                        let client_ref = Emt::new_id() as u32;
                        let sent = port
                            .desk
                            .convert(client_ref, etf, units, Instant::now())
                            .and_then(|payload| (port.send)(&mut port.desk, &payload));
                        match sent {
                            Ok(()) => {
                                info!("EMT conversion sent strategy={strategy} etf={} units={units} client_id={client_ref}", name(etf));
                                self.owners.insert(client_ref, strategy.clone());
                                self.open.insert(client_ref, id);
                                continue;
                            }
                            Err(error) => {
                                self.backoff.entry(id).or_default().reject(now);
                                format!("conversion: {error:#}")
                            }
                        }
                    }
                    Ok(None) => "conversion: waiting for the basket".into(),
                    Err(error) => format!("conversion: {error:#}"),
                };
                let last = self.logged.get(&(strategy.clone(), etf));
                if last.is_none_or(|(old, at)| *old != reason || now >= at + LOG_INTERVAL_US) {
                    let symbol = name(etf);
                    info!("EMT {reason} strategy={strategy} etf={symbol} target={target} holding={holding}");
                    self.logged.insert((strategy.clone(), etf), (reason, now));
                }
            }
        }
    }
}

/// Adjusts the basket targets. Returns the units to convert now, negative for
/// a redemption, or `None` while stocks are missing.
fn prepare(
    exec: &mut Exec,
    desk: &Desk,
    strategy: &str,
    etf: Key,
    gap: i64,
) -> Result<Option<i64>> {
    let basket = desk.basket(etf).context("no basket")?;
    let most = exec.config.account.max_etf_units;
    let units = (gap / basket.etf().unit).clamp(-most, most);
    ensure!(units != 0, "less than one unit is missing");
    if units > 0 {
        let plan = basket.creation_plan(units, |_, _| 0)?;
        let mut complete = true;
        for need in &plan.stocks {
            let stock = (need.market, need.symbol);
            adjust(exec, stock, strategy, need.required);
            complete &= standing(exec, stock, strategy).1 >= need.required;
        }
        return Ok(complete.then_some(units));
    }
    ensure!(basket.etf().can_redeem, "ETF is closed for redemption");
    for c in basket.components() {
        let Some(market) = c.market.filter(|_| c.replace != Replace::Must) else {
            continue;
        };
        let stock = (market, parse_symbol(&c.ticker)?);
        let (target, holding) = standing(exec, stock, strategy);
        let missing = (target - holding).max(0);
        adjust(exec, stock, strategy, -missing.min(c.quantity * -units));
    }
    Ok(Some(units))
}
