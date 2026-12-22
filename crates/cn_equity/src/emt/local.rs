//! Order books in the strategy's own thread, like the local mode of
//! `trade_signal`: only ticks cross the process boundary.

use super::book::{Book, Books};
use super::normalize::{Market, Side, Snap};
use super::raw::{RawSnap, RawTick, SZSE};
use super::sequence::{Continuity, Sequence};
use super::trade::Symbol;
use anyhow::Result;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;
use std::collections::HashMap;

/// Where `emt-l2` publishes `tick` and `snap`.
pub const SERVICES: &str = "dat_pbs/emt";
/// Subscriber queue lengths; a slower subscriber loses the oldest messages,
/// which shows as a gap.
pub const TICK_BUFFER: usize = 65_536;
pub const SNAP_BUFFER: usize = 16_384;

// Plain integers and byte arrays, without pointers.
unsafe impl ZeroCopySend for RawTick {}
unsafe impl ZeroCopySend for RawSnap {}

/// Opens a service with the settings both sides must share.
pub fn service<T: std::fmt::Debug + ZeroCopySend>(
    node: &Node<ipc::Service>,
    name: &str,
    buffer: usize,
) -> Result<PortFactory<ipc::Service, T, ()>> {
    Ok(node
        .service_builder(&ServiceName::new(name)?)
        .publish_subscribe::<T>()
        .max_publishers(1)
        .subscriber_max_buffer_size(buffer)
        .open_or_create()?)
}

/// Continuity by market and channel number.
pub struct Channels(Vec<Sequence>);
impl Default for Channels {
    fn default() -> Self {
        Self(vec![Sequence::default(); 2 << 16])
    }
}
impl Channels {
    pub fn index(raw: &RawTick) -> usize {
        usize::from(raw.channel) | usize::from(raw.market == SZSE) << 16
    }
    pub fn observe(&mut self, raw: &RawTick) -> Continuity {
        self.0[Self::index(raw)].observe(raw.seq)
    }
}

pub struct LocalBooks {
    ticks: Subscriber<ipc::Service, RawTick, ()>,
    channels: Channels,
    /// Channels that lost ticks today.
    gaps: Vec<bool>,
    books: Books,
    snaps: Subscriber<ipc::Service, RawSnap, ()>,
    /// Latest snapshot of each tracked security.
    latest: HashMap<(Market, Symbol), Option<RawSnap>>,
}
/// Best bid and ask in 1e-4 yuan and when they were current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quote {
    pub bid_e4: i64,
    pub ask_e4: i64,
    pub bid_quantity: i64,
    pub ask_quantity: i64,
    pub recv_ns: i64,
}
impl LocalBooks {
    /// Builds books for `securities` only. Start before the opening call
    /// auction: the ticks missed until then count as lost.
    pub fn open(
        services: &str,
        securities: impl IntoIterator<Item = (Market, Symbol)>,
    ) -> Result<Self> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let ticks = service(&node, &format!("{services}/tick"), TICK_BUFFER)?
            .subscriber_builder()
            .create()?;
        let snaps = service(&node, &format!("{services}/snap"), SNAP_BUFFER)?
            .subscriber_builder()
            .create()?;
        let mut books = Books::default();
        let mut latest = HashMap::new();
        for (market, symbol) in securities {
            books.track(market, &symbol);
            latest.insert((market, symbol), None);
        }
        Ok(Self {
            ticks,
            channels: Channels::default(),
            gaps: vec![false; 2 << 16],
            books,
            snaps,
            latest,
        })
    }
    /// Applies up to `budget` ticks and calls `on_change` for each one that
    /// belongs to a tracked security. Returns the number of ticks taken.
    pub fn poll(
        &mut self,
        budget: usize,
        mut on_change: impl FnMut(&RawTick, &Book),
    ) -> Result<usize> {
        while let Some(raw) = self.snaps.receive()? {
            let mut symbol = Symbol::default();
            symbol.copy_from_slice(&raw.symbol[..6]);
            if let Ok(market) = Market::from_raw(raw.market) {
                if let Some(latest) = self.latest.get_mut(&(market, symbol)) {
                    *latest = Some(*raw);
                }
            }
        }
        for taken in 0..budget {
            let Some(raw) = self.ticks.receive()? else {
                return Ok(taken);
            };
            let gap = &mut self.gaps[Channels::index(&raw)];
            match self.channels.observe(&raw) {
                Continuity::InOrder => {}
                Continuity::Gap { .. } => *gap = true,
                Continuity::Old => continue,
            }
            if let Some(book) = self.books.apply(&raw, *gap) {
                on_change(&raw, book);
            }
        }
        Ok(budget)
    }
    /// From the local book, or from the last snapshot when the book lost ticks or
    /// lacks a side: a late start leaves it empty. `None` without both sides or
    /// while they cross, as in a call auction. The snapshot also tells that a
    /// quiet book is still current.
    pub fn quote(&self, market: Market, symbol: &Symbol) -> Option<Quote> {
        let raw = self.latest.get(&(market, *symbol))?.as_ref();
        let snap = raw.and_then(|raw| Snap::from_raw(raw).ok());
        let snap_ns = snap.as_ref().map_or(0, |snap| snap.recv_ns);
        let book = self.books.get(market, symbol).filter(|book| !book.gap());
        let own = book.and_then(|book| {
            let recv_ns = book.recv_ns().max(snap_ns);
            Some((book.best(Side::Buy)?, book.best(Side::Sell)?, recv_ns))
        });
        let (bid, ask, recv_ns) = match (own, snap) {
            (Some(own), _) => own,
            (None, Some(snap)) => (snap.bids[0], snap.asks[0], snap_ns),
            (None, None) => return None,
        };
        (bid.price_e4 > 0 && bid.price_e4 < ask.price_e4).then_some(Quote {
            bid_e4: bid.price_e4,
            ask_e4: ask.price_e4,
            bid_quantity: bid.quantity_e3 / 1_000,
            ask_quantity: ask.quantity_e3 / 1_000,
            recv_ns,
        })
    }
    pub fn book(&self, market: Market, symbol: &Symbol) -> Option<&Book> {
        self.books.get(market, symbol)
    }
}
