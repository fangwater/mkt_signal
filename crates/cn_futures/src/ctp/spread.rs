//! CTP spread contracts are order routes only. Positions, risk reservations,
//! attribution and factual trades always remain on the outright legs.
use super::{text, HotEvent, RawEvent};
use crate::model::*;
use anyhow::{ensure, Context, Result};
use std::collections::HashMap;

#[cfg(any(feature = "ctp-sdk", test))]
pub(crate) mod route;

pub(crate) fn supports_fok(venue: Venue) -> bool {
    matches!(venue, Venue::Shfe | Venue::Ine)
}

fn supports_tif(venue: Venue, tif: TimeInForce) -> bool {
    match tif {
        TimeInForce::Day => false,
        TimeInForce::Fak => venue != Venue::Cffex,
        TimeInForce::Fok => supports_fok(venue),
    }
}

pub(crate) fn legs(venue: Venue, symbol: &str) -> Option<[Symbol; 2]> {
    let (kind, pair) = symbol.split_once(' ')?;
    let (a, b) = pair.split_once('&')?;
    if a == b || !is_future_symbol(venue, a) || !is_future_symbol(venue, b) {
        return None;
    }
    let same = a.trim_end_matches(char::is_numeric) == b.trim_end_matches(char::is_numeric);
    let expected = match (venue, same) {
        (Venue::Cffex, _) => return None,
        (Venue::Czce, true) => "SPD",
        (Venue::Czce, false) => "IPS",
        (_, true) => "SP",
        (Venue::Shfe | Venue::Ine, false) if a[a.len() - 4..] != b[b.len() - 4..] => return None,
        (_, false) => "SPC",
    };
    if kind != expected {
        return None;
    }
    Some([Symbol::new(a).ok()?, Symbol::new(b).ok()?])
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Rule {
    venue: Venue,
    pub symbol: Symbol,
    legs: [Symbol; 2],
    tick: f64,
    min: i32,
    max: i32,
    verified: [bool; 2],
}

#[derive(Default)]
pub(crate) struct Catalogue {
    rules: HashMap<(Venue, Symbol), Rule>,
    by_leg: HashMap<(Venue, Symbol), Vec<Symbol>>,
}

impl Catalogue {
    pub fn clear(&mut self) {
        self.rules.clear();
        self.by_leg.clear();
    }

    pub fn instrument(&mut self, venue: Venue, e: &RawEvent) -> Result<()> {
        let symbol: Symbol = text(&e.symbol)?;
        let Some(legs) = legs(venue, &symbol) else {
            return Ok(());
        };
        // A combination ExpireDate may be blank. Each outright must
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
            venue,
            symbol,
            legs,
            tick: e.price_tick,
            min: e.minimum,
            max: e.maximum,
            verified: [false; 2],
        };
        if let Some(old) = self.rules.insert((venue, symbol), rule) {
            ensure!(
                old == rule,
                "conflicting CTP spread catalogue rows for {symbol}"
            );
            return Ok(());
        }
        for leg in legs {
            let routes = self.by_leg.entry((venue, leg)).or_default();
            // Prefer a calendar roll, then the native symbol in lexical order.
            fn priority(name: &Symbol) -> (bool, &str) {
                (
                    name.starts_with("SPC ") || name.starts_with("IPS "),
                    name.as_str(),
                )
            }
            let idx = routes.partition_point(|existing| priority(existing) < priority(&symbol));
            routes.insert(idx, symbol);
        }
        Ok(())
    }

    pub fn has_leg(&self, symbol: &(Venue, Symbol)) -> bool {
        self.by_leg.contains_key(symbol)
    }

    pub fn verify(&mut self, (venue, requested): (Venue, Symbol), e: &RawEvent) -> Result<()> {
        let name: Symbol = text(&e.symbol)?;
        // ReqQryCombLeg also returns margin-only combinations.
        let Some(rule) = self.rules.get_mut(&(venue, name)) else {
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
    venue: Venue,
    time_in_force: TimeInForce,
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
    system: HashMap<(Venue, NativeId), OrderKey>,
    // An early fill has no front/session. Match only a locally sent order,
    // never guess across session-scoped historical OrderRefs.
    local: HashMap<(Venue, Reference), OrderKey>,
    #[cfg(any(feature = "ctp-sdk", test))]
    locked: HashMap<(Venue, Symbol), OrderKey>,
}

impl Orders {
    fn register(&mut self, p: Parent, system: NativeId) -> Result<()> {
        if let Some((old, bound)) = self.parents.get(&p.key) {
            ensure!(*old == p, "CTP spread parent identity changed");
            if system.is_empty() || *bound == system {
                return Ok(());
            }
            ensure!(bound.is_empty(), "CTP spread system ID changed");
        }
        if !system.is_empty() {
            ensure!(
                self.system
                    .get(&(p.venue, system))
                    .is_none_or(|key| *key == p.key),
                "conflicting CTP spread system ID"
            );
            self.system.insert((p.venue, system), p.key);
        }
        self.parents.insert(p.key, (p, system));
        Ok(())
    }

    /// One parent status supplies the matched quantity on each leg. Never
    /// infer either fill's price or book a trade from the status.
    pub fn project(&mut self, o: OrderUpdate, e: &HotEvent) -> Result<Option<[OrderUpdate; 2]>> {
        let Some(legs) = legs(o.venue, &o.symbol) else {
            ensure!(
                !self.parents.contains_key(&o.key),
                "outright callback for a CTP spread"
            );
            return Ok(None);
        };
        ensure!(
            o.limit_price.is_finite()
                && o.lots > 0
                && (0..=o.lots).contains(&o.traded)
                && (o.status != OrderStatus::Filled || o.traded == o.lots)
                && (o.status != OrderStatus::Rejected || o.traded == 0)
                && supports_tif(o.venue, o.time_in_force)
                && (o.time_in_force != TimeInForce::Fok
                    || !o.status.terminal()
                    || o.traded == 0
                    || o.traded == o.lots),
            "unsupported or malformed CTP spread order {}",
            o.symbol
        );
        let [first_offset, second] = if o.venue.separate_close_dates() {
            ensure!(
                e.is_swap_order == 0 && e.second_hedge == b'1',
                "invalid SHFE/INE spread flags"
            );
            let dated = |code| match code {
                48 => Ok(Offset::Open),
                51 => Ok(Offset::CloseToday),
                49 | 52 => Ok(Offset::CloseYesterday),
                _ => anyhow::bail!("missing or invalid SHFE/INE spread offset"),
            };
            [dated(e.offset)?, dated(i32::from(e.second_offset))?]
        } else {
            ensure!(
                matches!(e.second_hedge, 0 | b'1')
                    && matches!(e.offset, 48 | 49)
                    && e.is_swap_order <= 1,
                "invalid spread swap flags"
            );
            // DCE, GFEX and CZCE specify one offset and the swap flag.
            let second = match (o.offset, e.is_swap_order) {
                (Offset::Open, 1) => Offset::Close,
                (Offset::Close, 1) => Offset::Open,
                _ => o.offset,
            };
            ensure!(
                e.second_offset == 0
                    || e.second_offset == if second == Offset::Open { b'0' } else { b'1' },
                "spread second offset conflicts with IsSwapOrder"
            );
            [o.offset, second]
        };
        let p = Parent {
            venue: o.venue,
            time_in_force: o.time_in_force,
            key: o.key,
            symbol: o.symbol,
            legs,
            side: o.side,
            offsets: [first_offset, second],
            lots: o.lots,
        };
        self.register(p, o.system_id)?;
        // The spread limit is not an outright price. Query recovery only
        // accepts terminal IOC parents and stores no fictitious leg limit.
        let first = OrderUpdate {
            symbol: legs[0],
            offset: first_offset,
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
        let venue = fill.identity.venue;
        if venue == Venue::Cffex {
            return Ok(());
        }
        let key = self
            .system
            .get(&(venue, fill.system_id))
            .or_else(|| {
                combination_derived
                    .then(|| self.local.get(&(venue, fill.order_ref)))
                    .flatten()
            })
            .copied();
        let Some(key) = key else {
            ensure!(!combination_derived, "unmatched CTP combination trade");
            return Ok(());
        };
        let &(p, _) = self
            .parents
            .get(&key)
            .context("missing CTP spread parent")?;
        ensure!(!fill.system_id.is_empty(), "missing CTP spread system ID");
        if venue.separate_close_dates() && fill.offset == Offset::Close {
            fill.offset = Offset::CloseYesterday;
        }
        let i = usize::from(p.legs[0] != fill.identity.symbol);
        ensure!(
            p.legs[i] == fill.identity.symbol
                && p.offsets[i] == fill.offset
                && fill.identity.side == if i == 0 { p.side } else { p.side.opposite() }
                && (fill.order_ref.is_empty() || fill.order_ref == key.order_ref),
            "CTP spread fill conflicts with parent"
        );
        self.register(p, fill.system_id)?;
        fill.order_key = Some(if i == 0 { key } else { second_key(key)? });
        Ok(())
    }
}
