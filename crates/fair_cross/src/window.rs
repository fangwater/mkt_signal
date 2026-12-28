//! D 是实际可见时刻。只有严格越过终点的行情水位才能结算，不用到达时的下一档代替终点。
use crate::{Top, MAX_AGE};
use serde::Serialize;
use std::collections::VecDeque;

#[derive(Default, Clone, Copy, Serialize, Debug)]
pub struct ErrorTotals {
    pub sse: f64,
    pub absolute: f64,
    pub same_direction: u64,
}
impl ErrorTotals {
    fn add(&mut self, y: f64, p: f64) {
        self.sse += (p - y).powi(2);
        self.absolute += (p - y).abs();
        self.same_direction += u64::from(y * p > 0.);
    }
}

#[derive(Default, Clone, Copy, Serialize, Debug)]
pub struct Scores {
    pub n: u64,
    pub moved: u64,
    pub unchanged: ErrorTotals,
    /// Fixed fair_price for Binance, reversion-only for venue predictions.
    pub reference: ErrorTotals,
    pub online: ErrorTotals,
}
impl Scores {
    pub fn record(&mut self, y: f64, reference: f64, online: f64) {
        self.n += 1;
        self.moved += u64::from(y != 0.);
        self.unchanged.add(y, 0.);
        self.reference.add(y, reference);
        self.online.add(y, online);
    }
}

#[derive(Default, Clone, Copy, Serialize, Debug)]
pub struct Counts {
    pub started: u64,
    pub closed: u64,
    pub pending: usize,
    pub expired: u64,
    pub bad_endpoint: u64,
    pub overflow: u64,
    pub discarded: u64,
}
pub(crate) struct Window<T> {
    waiting: VecDeque<(i64, T)>,
    counts: Counts,
}
impl<T> Window<T> {
    pub fn new(cap: usize) -> Self {
        Self {
            waiting: VecDeque::with_capacity(cap),
            counts: Counts::default(),
        }
    }
    pub fn counts(&self) -> Counts {
        Counts {
            pending: self.waiting.len(),
            ..self.counts
        }
    }
    pub fn reset(&mut self) {
        self.counts.discarded += self.waiting.len() as u64;
        self.waiting.clear();
    }
    pub fn expire(&mut self, now: i64) {
        while self
            .waiting
            .front()
            .is_some_and(|(t, _)| now - *t > 2_000_000)
        {
            self.waiting.pop_front();
            self.counts.expired += 1;
        }
    }
    /// 当前源毫秒仍可收到修正。只替换同组未成熟的最后一笔起点。
    pub fn withdraw_last(&mut self, matches: impl FnOnce(&T) -> bool) {
        if self.waiting.back().is_some_and(|(_, p)| matches(p)) {
            self.waiting.pop_back();
            self.counts.started -= 1;
        }
    }
    pub fn push(&mut self, end: i64, p: T) {
        self.counts.started += 1;
        if self.waiting.len() == self.waiting.capacity() {
            self.counts.overflow += 1;
            return;
        }
        self.waiting.push_back((end, p));
    }
    pub fn confirm(
        &mut self,
        previous: Option<Top>,
        source: i64,
        mut learn: impl FnMut(i64, T, Top),
    ) {
        while self.waiting.front().is_some_and(|(t, _)| *t < source) {
            let Some((end, sample)) = self.waiting.pop_front() else {
                break;
            };
            if let Some(q) = previous.filter(|q| q.fresh(end, MAX_AGE)) {
                self.counts.closed += 1;
                learn(end, sample, q);
            } else {
                self.counts.bad_endpoint += 1;
            }
        }
    }
}
