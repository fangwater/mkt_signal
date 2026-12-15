//! DCE spread contracts are order routes only. Positions, risk reservations,
//! attribution and factual trades always remain on the outright legs.
use super::{text, HotEvent, RawEvent};
use crate::model::*;
use anyhow::{ensure, Context, Result};
use std::collections::HashMap;

#[cfg(any(feature = "ctp-sdk", test))]
pub(crate) mod route;

pub(crate) fn legs(symbol: &str) -> Option<[Symbol; 2]> {
    let (kind, pair) = symbol.split_once(' ')?;
    let (a, b) = pair.split_once('&')?;
    if a == b || !is_future_symbol(Venue::Dce, a) || !is_future_symbol(Venue::Dce, b) {
        return None;
    }
    let same = a.trim_end_matches(char::is_numeric) == b.trim_end_matches(char::is_numeric);
    if !matches!((kind, same), ("SP", true) | ("SPC", false)) {
        return None;
    }
    Some([Symbol::new(a).ok()?, Symbol::new(b).ok()?])
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Rule {
    pub symbol: Symbol,
    legs: [Symbol; 2],
    tick: f64,
    min: i32,
    max: i32,
    verified: [bool; 2],
}

#[derive(Default)]
pub(crate) struct Catalogue {
    rules: HashMap<Symbol, Rule>,
    by_leg: HashMap<Symbol, Vec<Symbol>>,
}

impl Catalogue {
    pub fn clear(&mut self) {
        self.rules.clear();
        self.by_leg.clear();
    }

    pub fn instrument(&mut self, e: &RawEvent) -> Result<()> {
        let symbol: Symbol = text(&e.symbol)?;
        let Some(legs) = legs(&symbol) else {
            return Ok(());
        };
        // DCE combination ExpireDate may be blank. Each outright must
        // independently have current, unexpired rules and continuous status.
        if e.active != 1
            || !e.price_tick.is_finite()
            || e.price_tick <= 0.0
            || e.minimum < 1
            || e.maximum < e.minimum
        {
            return Ok(());
        }
        let rule = Rule {
            symbol,
            legs,
            tick: e.price_tick,
            min: e.minimum,
            max: e.maximum,
            verified: [false; 2],
        };
        if let Some(old) = self.rules.insert(symbol, rule) {
            ensure!(
                old == rule,
                "conflicting DCE spread catalogue rows for {symbol}"
            );
            return Ok(());
        }
        for leg in legs {
            let routes = self.by_leg.entry(leg).or_default();
            // Prefer a calendar roll, then the native symbol in lexical order.
            let idx = routes.partition_point(|existing| existing < &symbol);
            routes.insert(idx, symbol);
        }
        Ok(())
    }

    pub fn has_leg(&self, symbol: &Symbol) -> bool {
        self.by_leg.contains_key(symbol)
    }

    pub fn verify(&mut self, requested: Symbol, e: &RawEvent) -> Result<()> {
        let name: Symbol = text(&e.symbol)?;
        // ReqQryCombLeg also returns margin-only combinations.
        let Some(rule) = self.rules.get_mut(&name) else {
            return Ok(());
        };
        let leg: Symbol = text(&e.product)?;
        ensure!(leg == requested, "CTP spread leg differs from request");
        let i = if rule.legs[0] == leg { 0 } else { 1 };
        ensure!(rule.legs[i] == leg, "unexpected leg for {name}");
        rule.verified[i] = e.status == i as i32 && e.direction == 48 + i as i32 && e.volume == 1;
        Ok(())
    }
}

pub(crate) fn second_key(key: OrderKey) -> Result<OrderKey> {
    Ok(OrderKey {
        session: Session::format(format_args!("{}:L2", key.session))?,
        ..key
    })
}

pub(crate) fn second_leg(key: &OrderKey) -> bool {
    key.session.starts_with("ctp:") && key.session.ends_with(":L2")
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Parent {
    key: OrderKey,
    symbol: Symbol,
    legs: [Symbol; 2],
    side: Side,
    offsets: [Offset; 2],
    lots: i32,
}

#[derive(Default)]
pub(crate) struct Orders {
    parents: HashMap<OrderKey, (Parent, NativeId)>,
    system: HashMap<NativeId, OrderKey>,
    // An early fill has no front/session. Match only a locally sent order,
    // never guess across session-scoped historical OrderRefs.
    local: HashMap<Reference, OrderKey>,
    #[cfg(any(feature = "ctp-sdk", test))]
    locked: HashMap<Symbol, OrderKey>,
}

impl Orders {
    fn register(&mut self, p: Parent, system: NativeId) -> Result<()> {
        if let Some((old, bound)) = self.parents.get(&p.key) {
            ensure!(*old == p, "DCE spread parent identity changed");
            if system.is_empty() || *bound == system {
                return Ok(());
            }
            ensure!(bound.is_empty(), "DCE spread system ID changed");
        }
        if !system.is_empty() {
            ensure!(
                self.system.get(&system).is_none_or(|key| *key == p.key),
                "conflicting DCE spread system ID"
            );
            self.system.insert(system, p.key);
        }
        self.parents.insert(p.key, (p, system));
        Ok(())
    }

    /// One parent status supplies the matched quantity on each leg. Never
    /// infer either fill's price or book a trade from the status.
    pub fn project(&mut self, o: OrderUpdate, e: &HotEvent) -> Result<Option<[OrderUpdate; 2]>> {
        if o.venue != Venue::Dce {
            return Ok(None);
        }
        let Some(legs) = legs(&o.symbol) else {
            ensure!(
                !self.parents.contains_key(&o.key),
                "outright callback for a DCE spread"
            );
            return Ok(None);
        };
        ensure!(
            o.time_in_force == TimeInForce::Fak
                && matches!(e.second_hedge, 0 | b'1')
                && matches!(e.offset, 48 | 49)
                && e.is_swap_order <= 1
                && o.limit_price.is_finite()
                && o.lots > 0
                && (0..=o.lots).contains(&o.traded),
            "unsupported or malformed DCE spread order {}",
            o.symbol
        );
        // DCE specifies one offset and the swap flag. Some reports also
        // carry the expanded second offset, which must agree with both.
        let second = match (o.offset, e.is_swap_order) {
            (Offset::Open, 1) => Offset::Close,
            (Offset::Close, 1) => Offset::Open,
            _ => o.offset,
        };
        ensure!(
            e.second_offset == 0
                || e.second_offset == if second == Offset::Open { b'0' } else { b'1' },
            "DCE spread second offset conflicts with IsSwapOrder"
        );
        let p = Parent {
            key: o.key,
            symbol: o.symbol,
            legs,
            side: o.side,
            offsets: [o.offset, second],
            lots: o.lots,
        };
        self.register(p, o.system_id)?;
        // The spread limit is not an outright price. Query recovery only
        // accepts terminal IOC parents and stores no fictitious leg limit.
        let first = OrderUpdate {
            symbol: legs[0],
            limit_price: 0.0,
            ..o
        };
        let other = OrderUpdate {
            key: second_key(o.key)?,
            symbol: legs[1],
            side: o.side.opposite(),
            offset: second,
            ..first
        };
        Ok(Some([first, other]))
    }

    pub fn link(&mut self, fill: &mut Fill, combination_derived: bool) -> Result<()> {
        if fill.identity.venue != Venue::Dce {
            return Ok(());
        }
        let key = self
            .system
            .get(&fill.system_id)
            .or_else(|| {
                combination_derived
                    .then(|| self.local.get(&fill.order_ref))
                    .flatten()
            })
            .copied();
        let Some(key) = key else {
            ensure!(!combination_derived, "unmatched DCE combination trade");
            return Ok(());
        };
        let &(p, _) = self
            .parents
            .get(&key)
            .context("missing DCE spread parent")?;
        ensure!(!fill.system_id.is_empty(), "missing DCE spread system ID");
        let i = usize::from(p.legs[0] != fill.identity.symbol);
        ensure!(
            p.legs[i] == fill.identity.symbol
                && p.offsets[i] == fill.offset
                && fill.identity.side == if i == 0 { p.side } else { p.side.opposite() }
                && (fill.order_ref.is_empty() || fill.order_ref == key.order_ref),
            "DCE spread fill conflicts with parent"
        );
        self.register(p, fill.system_id)?;
        fill.order_key = Some(if i == 0 { key } else { second_key(key)? });
        Ok(())
    }
}
