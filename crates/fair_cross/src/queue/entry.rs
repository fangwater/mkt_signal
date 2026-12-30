//! 一个策略槽一条有界行情流。按本地接收顺序记录，按 New 事件时间定位盘口。
//! 只在发送到确认及首张后续 BBO 之间写入。任何取样都不等待下一帧行情。
use super::QueueL1;
use crate::{order_value::Fifo, Top, MAX_AGE};
use serde::Serialize;

const CAPACITY: usize = 64;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EntryEvent {
    /// 发单时策略读到的盘口。visible_us 是采样时间，不回填为原始网络到达时间。
    Submit {
        visible_us: i64,
        top: Top,
    },
    Bbo {
        visible_us: i64,
        top: Top,
    },
    Trade {
        visible_us: i64,
        source_us: i64,
        side: i8,
        price: f64,
        quantity: f64,
    },
}
impl EntryEvent {
    fn top(self) -> Option<Top> {
        match self {
            Self::Submit { top, .. } | Self::Bbo { top, .. } => Some(top),
            Self::Trade { .. } => None,
        }
    }
    pub fn visible_us(self) -> i64 {
        match self {
            Self::Submit { visible_us, .. }
            | Self::Bbo { visible_us, .. }
            | Self::Trade { visible_us, .. } => visible_us,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryError {
    Time,
    Gap,
    Overflow,
    OffLevel,
}

/// 事件索引从本次发单起算。严格区分确认当时可见的前缀与晚到的补充记录。
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Window {
    pub sent_us: i64,
    pub entry_us: i64,
    pub ack_us: i64,
    pub as_of_us: i64,
    pub price: f64,
    pub side: i8,
    pub at_ack: usize,
    pub supplement: bool,
    pub count: usize,
    pub before: Option<usize>,
    pub after: Option<usize>,
    pub error: Option<EntryError>,
    #[serde(skip)]
    first: u64,
}

pub struct EntryBuffer {
    events: [Option<EntryEvent>; CAPACITY],
    first: u64,
    end: u64,
    last: Option<Top>,
    error: Option<EntryError>,
    side: i8,
    price: f64,
    sent_us: i64,
    window: Option<Window>,
}
impl Default for EntryBuffer {
    fn default() -> Self {
        Self {
            events: [None; CAPACITY],
            first: 0,
            end: 0,
            last: None,
            error: Some(EntryError::Gap),
            side: 0,
            price: 0.,
            sent_us: 0,
            window: None,
        }
    }
}
impl EntryBuffer {
    pub fn start(&mut self, sent_us: i64, price: f64, side: i8, top: Option<Top>) {
        self.first = self.end;
        self.window = None;
        self.side = side;
        self.price = price;
        self.sent_us = sent_us;
        self.error = None;
        self.last = top.filter(|b| b.valid() && b.fresh(sent_us, MAX_AGE));
        if let Some(top) = self.last {
            self.push(EntryEvent::Submit {
                visible_us: sent_us,
                top,
            });
        } else {
            self.gap();
        }
    }

    pub fn gap(&mut self) {
        self.error = Some(EntryError::Gap);
    }

    fn push(&mut self, e: EntryEvent) {
        if self.error.is_some() {
            return;
        }
        if self.end - self.first >= CAPACITY as u64 {
            self.error = Some(EntryError::Overflow);
            return;
        }
        self.events[self.end as usize % CAPACITY] = Some(e);
        self.end += 1;
    }

    pub fn window(&self) -> Option<Window> {
        self.window
    }

    /// 返回窗口内的原始事件，已覆盖的槽绝不借用下一版本数据。
    pub fn event(&self, w: Window, i: usize) -> Option<EntryEvent> {
        if i >= w.count || w.first > self.end || self.end - w.first > CAPACITY as u64 {
            return None;
        }
        self.events[(w.first as usize + i) % CAPACITY]
    }

    pub fn waiting_after(&self) -> bool {
        self.window.is_some_and(|w| {
            w.after.is_none() && matches!(w.error, None | Some(EntryError::OffLevel))
        })
    }

    /// 同一条 BBO 可能从原始流和重定价路径各来一次。
    pub fn level(&mut self, now: i64, b: Top) {
        if self.window.is_some() && !self.waiting_after() {
            return;
        }
        if !b.valid() || !b.fresh(now, MAX_AGE) {
            self.gap();
            return;
        }
        if self.last.is_some_and(|old| {
            old.source_us > b.source_us
                || (old.source_us == b.source_us
                    && old.bid == b.bid
                    && old.ask == b.ask
                    && old.bid_size == b.bid_size
                    && old.ask_size == b.ask_size)
        }) {
            return;
        }
        self.last = Some(b);
        self.push(EntryEvent::Bbo {
            visible_us: now,
            top: b,
        });
    }

    pub fn trade(&mut self, now: i64, t: i64, side: i8, price: f64, qty: f64) {
        if self.window.is_some() && !self.waiting_after() {
            return;
        }
        if t > 0
            && t <= now
            && matches!(side, 1 | -1)
            && qty > 0.
            && qty.is_finite()
            && price > 0.
            && price.is_finite()
        {
            self.push(EntryEvent::Trade {
                visible_us: now,
                source_us: t,
                side,
                price,
                quantity: qty,
            });
        }
    }

    fn size(&self, b: Top) -> Option<f64> {
        let (p, q) = if self.side == 1 {
            (b.bid, b.bid_size)
        } else {
            (b.ask, b.ask_size)
        };
        (p == self.price).then_some(q)
    }

    /// New 到达后若尚无后续盘口，仅补充已送达的第一张严格晚于 New 的一档。
    /// 同毫秒原始事件留在窗口中，不将其判定为先于或晚于 New。
    pub fn follow(&mut self, now: i64, b: Top) -> Option<Window> {
        if !self.waiting_after() {
            return None;
        }
        let mut w = self.window?;
        let old_count = self.end - self.first;
        self.level(now, b);
        if self.error.is_none() && old_count == self.end - self.first {
            return None;
        }
        if now - w.entry_us > MAX_AGE {
            self.gap();
        }
        w.supplement = true;
        w.count = (self.end - self.first) as usize;
        w.as_of_us = now;
        w.error = self.error.or(w.error);
        if self.error.is_none() {
            if b.source_us / 1000 < w.entry_us / 1000 {
                w.before = Some(w.count - 1);
            } else if b.source_us / 1000 > w.entry_us / 1000 {
                w.after = Some(w.count - 1);
            }
        }
        self.window = Some(w);
        (w.after.is_some() || self.error.is_some()).then_some(w)
    }

    /// 确认当时仅使用已经到达的事件。入队前找最后一张一档，禁止跳过异价盘口。
    pub fn confirm(&mut self, event_us: i64, now: i64) -> Result<(Fifo, QueueL1), EntryError> {
        let count = (self.end - self.first) as usize;
        let mut w = Window {
            sent_us: self.sent_us,
            entry_us: event_us,
            ack_us: now,
            as_of_us: now,
            price: self.price,
            side: self.side,
            at_ack: count,
            supplement: false,
            count,
            before: None,
            after: None,
            error: self.error,
            first: self.first,
        };
        if event_us <= 0
            || event_us > now
            || event_us / 1000 < self.sent_us / 1000
            || now - event_us > MAX_AGE
        {
            w.error = Some(EntryError::Time);
        }
        for i in 0..count {
            let Some(e) = self.event(w, i) else { continue };
            if e.visible_us() > now {
                w.error = Some(EntryError::Time);
                break;
            }
            if let Some(b) = e.top() {
                if i == 0 || b.source_us / 1000 < event_us / 1000 {
                    w.before = Some(i);
                }
                if b.source_us / 1000 > event_us / 1000 && w.after.is_none() {
                    w.after = Some(i);
                }
            }
        }
        let result = self.reconstruct(w);
        w.error = result.as_ref().err().copied();
        self.window = Some(w);
        result
    }

    fn reconstruct(&self, w: Window) -> Result<(Fifo, QueueL1), EntryError> {
        if let Some(err) = w.error {
            return Err(err);
        }
        let index = w.before.ok_or(EntryError::Gap)?;
        let b = self
            .event(w, index)
            .and_then(EntryEvent::top)
            .ok_or(EntryError::Gap)?;
        if !b.fresh(w.ack_us, MAX_AGE) {
            return Err(EntryError::Gap);
        }
        let size = self.size(b).ok_or(EntryError::OffLevel)?;
        let mut book = QueueL1::join(self.price, size, b.source_us).ok_or(EntryError::OffLevel)?;
        let mut fifo = Fifo::at_entry(b.source_us, size, w.entry_us, w.ack_us);
        // 不同频道可交错到达，入队后的逐笔甚至可能早于最后一张入队前的 BBO 到达。
        for i in 0..w.count {
            match self.event(w, i).ok_or(EntryError::Gap)? {
                EntryEvent::Bbo { top, .. } if i > index => {
                    let size = self.size(top).ok_or(EntryError::OffLevel)?;
                    if !fifo.level(top.source_us, size) {
                        return Err(EntryError::Gap);
                    }
                    book = book
                        .update(self.price, size, top.source_us)
                        .ok_or(EntryError::Gap)?;
                }
                EntryEvent::Trade {
                    source_us: t,
                    side,
                    price,
                    quantity,
                    ..
                } if t / 1000 > w.entry_us / 1000 && side == -self.side => {
                    if price == self.price {
                        fifo.print(t, quantity);
                    } else if f64::from(self.side) * (price - self.price) < 0. {
                        return Err(EntryError::OffLevel);
                    }
                }
                _ => {}
            }
        }
        Ok((fifo, book))
    }
}
