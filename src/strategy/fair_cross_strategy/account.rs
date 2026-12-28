//! IPC 已按交易所和账户 scope 校验。此处只限制新增库存，不借用全局停机状态。
use super::{FairPortfolio, Shared, BINANCE};
use crate::pre_trade::{params_load::PreTradeParamsLoader, unimmr_open_lock::UnimmrOpenLock};
use fair_cross::sizing::GATE;
use mkt_parsers::msg::basic_account_msg::BasicAccountRiskMsg;
use serde::Serialize;

/// 与限时账户的 liquidate_at 共用。必须有真实的正维持保证金，不能由缺失字段推断。
pub const TRIAL_LIQUIDATION_LINE: f64 = 1.05;

/// 三个位依序表示 Bitget、Gate、Binance RX。每一所只能恢复自己的位。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct OpenLock {
    pub unimmr: u8,
    pub no_margin: u8,
    pub unknown: u8,
}
impl OpenLock {
    pub fn blocked(self) -> bool {
        self.unimmr | self.no_margin | self.unknown != 0
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct RiskChange {
    pub venue: usize,
    pub timestamp_ms: i64,
    pub ratio: Option<f64>,
    pub trigger: f64,
    pub recover: f64,
    pub locks: OpenLock,
    pub liquidation_risk: bool,
}

#[derive(Default)]
pub(super) struct Risk {
    pub(super) locks: OpenLock,
    last_ms: [i64; 3],
}

impl Shared {
    /// 已预留的 RX 承接可以穿过组合 Open Lock，但不能越过 RX 自己明确的额度限制。
    /// 只减仓无需新增保证金。已挂的承接单已冻结额度，不能仅为改挂 IOC 而丢掉队列。
    pub(super) fn rx_hedge_allowed(&self, asset: usize, side: i8) -> bool {
        let limits = self.risk.locks;
        (limits.no_margin | limits.unknown) & (1 << BINANCE) == 0
            || self
                .book
                .positions(asset)
                .is_some_and(|p| p[BINANCE] * i64::from(side) < 0)
    }
}

impl FairPortfolio {
    pub fn open_lock(&self) -> OpenLock {
        self.0.borrow().risk.locks
    }

    /// WS 只推进当前账户的风险位，不改仓位、未决量或核账水位。相同时间戳只允许收紧。
    pub fn account_risk(&self, venue: usize, msg: &BasicAccountRiskMsg) -> Option<RiskChange> {
        let mut x = self.0.borrow_mut();
        let risk = &mut x.risk;
        let last = risk.last_ms.get_mut(venue)?;
        if msg.timestamp <= 0 || msg.timestamp < *last {
            return None;
        }
        let newer = msg.timestamp > *last;
        *last = msg.timestamp;
        let bit = 1u8 << venue;
        let before = risk.locks;
        let p = PreTradeParamsLoader::instance();
        let trigger = p.unimmr_trigger_line();
        let recover = p.unimmr_recover_line();
        let mm = msg.maintenance_margin_usd;
        let available = msg.available_margin_usd;
        // Gate 的 R 已由解析器除以 100。无维持保证金时可报告 0，
        // 但不能把 RX ratio_only(0) 或不完整消息解释成已恢复。
        let empty_gate = venue == GATE
            && mm == 0.
            && msg.margin_ratio == 0.
            && msg.actual_equity_usd.is_finite()
            && msg.actual_equity_usd > 0.
            && available.is_finite()
            && available > 0.;
        let ratio = if empty_gate {
            f64::INFINITY
        } else {
            msg.margin_ratio
        };
        let has_mm = mm.is_finite() && mm > 0.;
        let known =
            (ratio.is_finite() && (ratio > 0. || has_mm)) || (ratio == f64::INFINITY && mm == 0.);
        if !known {
            risk.locks.unknown |= bit;
        } else {
            if newer {
                risk.locks.unknown &= !bit;
            }
            let locked =
                UnimmrOpenLock::next_locked(before.unimmr & bit != 0, ratio, trigger, recover);
            if locked {
                risk.locks.unimmr |= bit;
            } else if newer {
                risk.locks.unimmr &= !bit;
            }
        }
        if available.is_finite() {
            if available <= 0. {
                risk.locks.no_margin |= bit;
            } else if newer {
                risk.locks.no_margin &= !bit;
            }
        }
        let liquidation_risk = has_mm && ratio.is_finite() && ratio <= TRIAL_LIQUIDATION_LINE;
        (before != risk.locks || liquidation_risk).then_some(RiskChange {
            venue,
            timestamp_ms: msg.timestamp,
            ratio: msg.margin_ratio.is_finite().then_some(msg.margin_ratio),
            trigger,
            recover,
            locks: risk.locks,
            liquidation_risk,
        })
    }
}
