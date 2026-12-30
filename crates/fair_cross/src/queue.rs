//! 纯 BBO 观察器。队前量是情景估计，不能生成成交或修改仓位。
//! 以加入前的同侧显示量为起点；传入的是同一合约单位下的外部显示量。
use serde::Serialize;

mod entry;
pub use entry::{EntryBuffer, EntryError, EntryEvent, Window};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(usize)]
pub enum Position {
    Ahead = 0,
    AtFront = 1,
    PastFront = 2,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Checkpoint {
    pub progress: bool,
    pub position: Position,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq)]
pub struct QueueL1 {
    pub price: f64,
    pub displayed: f64,
    pub front_first: f64,
    pub proportional: f64,
    pub back_first: f64,
    pub source_us: i64,
}

impl QueueL1 {
    #[inline]
    pub fn join(price: f64, size: f64, source_us: i64) -> Option<Self> {
        (price.is_finite() && price > 0. && size.is_finite() && size > 0. && source_us > 0)
            .then_some(Self {
                price,
                displayed: size,
                front_first: size,
                proportional: size,
                back_first: size,
                source_us,
            })
    }

    /// 调用方必须用返回值替换旧值。失档、时钟回退、无效量或缺口后不猜测队位。
    /// 同价补量排到后面。减少量分别假设优先在前、按量、优先在后。
    #[inline]
    pub fn update(mut self, price: f64, size: f64, source_us: i64) -> Option<Self> {
        if price != self.price || !(size > 0. && size.is_finite()) || source_us < self.source_us {
            return None;
        }
        if size < self.displayed {
            // 浮点消减可能比实际剩余量大一个 ULP。先保证上下界有序。
            self.front_first = (self.front_first - (self.displayed - size))
                .max(0.)
                .min(size);
            self.back_first = self.back_first.min(size);
            self.proportional = (self.proportional * (size / self.displayed))
                .clamp(self.front_first, self.back_first);
        }
        self.displayed = size;
        self.source_us = source_us;
        Some(self)
    }
}
