use super::{book::Load, nonnegative, positive, Limits, BINANCE, BITGET, GATE};
use serde::{Deserialize, Serialize};

/// 原生风险字段必须与所用账户一致。Bitget 的 mmr 是金额。
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(tag = "mode", deny_unknown_fields)]
pub enum Native {
    BitgetUTA { effective_equity: f64 },
    GateUA { r_percent: f64 },
    BinanceRXPM { uni_mmr: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    /// 最近一次有效风险观测的本地时间（WS Accounts 或完整核验）。不是 Ping 时间。
    pub ts_us: i64,
    /// 最近完整核验的截止时点。普通账户推送只更新 ts_us。
    pub reconciled_us: i64,
    pub ws_healthy: bool,
    pub recovery_ready: bool,
    pub native: Native,
    pub verified_one_way: bool,
    pub equity: f64,
    pub collateral: f64,
    pub available: f64,
    pub maintenance: f64,
    pub zero_mm_verified: bool,
    /// 已包含其他业务的在途开仓、仓位和对应承接预占。不得包含本引擎管理的标的。
    pub other_gross: f64,
    pub stress: f64,
    /// 已冻结且权益和余额尚未扣减的净转出预占，接收方未到账前不得加款。
    pub extra_debit: f64,
    pub max_gross: f64,
    pub max_leverage: f64,
    pub open_above: f64,
    pub liquidate_at: f64,
    pub warning: bool,
    pub takeover: bool,
    pub buy_open: bool,
    pub sell_open: bool,
    pub reduce: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    pub ts_us: i64,
    /// 历史回放必须提供快照覆盖终点。运行中由私有流推进，独立对账没有到期动作。
    #[serde(deserialize_with = "replay_end")]
    pub valid_until_us: Option<i64>,
    /// 只接受对齐本地累计成交增量序号的全量账户快照。
    pub fill_seq: u64,
    pub reconciled: bool,
    pub transfer_pending: bool,
    pub accounts: [Account; 3],
}

// 文件中的历史帧不能通过省略字段或写 null 取得实时流权限。
fn replay_end<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    i64::deserialize(d).map(Some)
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Latch {
    locked: bool,
    count: u8,
}
impl Latch {
    fn sample(&mut self, trip: bool, healthy: bool, fresh: bool) {
        if trip {
            self.locked = true;
            self.count = 0;
        } else if !healthy {
            self.count = 0;
        } else if fresh && self.locked {
            self.count += 1;
            if self.count >= 2 {
                *self = Self::default();
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct Balance {
    pub capital: f64,
    pub gross: f64,
    pub free: f64,
    pub cover: f64,
    pub maintenance: f64,
    pub open_above: f64,
    pub leverage_cap: f64,
    pub halt: bool,
    pub joint_lock: bool,
    pub local_lock: bool,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Locks {
    joint: Latch,
    local: Latch,
}

impl Account {
    fn native_ratio(self) -> f64 {
        match self.native {
            Native::GateUA { r_percent } => r_percent / 100.,
            Native::BitgetUTA { effective_equity } => {
                if self.maintenance > 0. {
                    effective_equity / self.maintenance
                } else {
                    0.
                }
            }
            Native::BinanceRXPM { uni_mmr } => uni_mmr,
        }
    }
    pub(super) fn valid(&self, v: usize, frame_us: i64) -> bool {
        let correct = matches!(
            (v, self.native),
            (BITGET, Native::BitgetUTA { .. })
                | (GATE, Native::GateUA { .. })
                | (BINANCE, Native::BinanceRXPM { .. })
        );
        correct
            && self.verified_one_way
            && !matches!(self.native, Native::BitgetUTA { effective_equity } if !effective_equity.is_finite())
            && self.reconciled_us > 0
            && self.reconciled_us <= self.ts_us
            && self.ts_us <= frame_us
            && [
                self.equity,
                self.collateral,
                self.available,
                self.native_ratio(),
            ]
            .iter()
            .all(|x| x.is_finite())
            && [
                self.maintenance,
                self.stress,
                self.extra_debit,
                self.other_gross,
            ]
            .into_iter()
            .all(nonnegative)
            && [
                self.max_leverage,
                self.max_gross,
                self.liquidate_at,
                self.open_above,
            ]
            .into_iter()
            .all(positive)
            && self.liquidate_at <= self.open_above
            && (self.maintenance > 0. || self.zero_mm_verified)
    }
    pub(super) fn balance(self, used: Load, locks: Locks) -> Balance {
        let loss = self.stress + self.extra_debit + used.loss();
        let native = self.native_ratio();
        let pledged = if self.maintenance > 0. {
            self.collateral.min(self.maintenance * native)
        } else if let Native::BitgetUTA { effective_equity } = self.native {
            self.collateral.min(effective_equity)
        } else {
            self.collateral
        };
        let maintenance = self.maintenance + used.mm();
        let cover = pledged - loss;
        let capital = self.equity.min(self.collateral) - loss;
        let free = self.available - loss - used.im();
        let gross = self.other_gross + used.gross();
        let open_above = 2_f64.max(self.open_above);
        let leverage_cap = 2.55_f64.min(self.max_leverage);
        let halt = self.takeover || (self.maintenance > 0. && native <= self.liquidate_at);
        let joint_lock = locks.joint.locked
            || halt
            || self.warning
            || capital <= 0.
            || gross >= 3. * capital
            || cover <= open_above * maintenance;
        let local_lock = locks.local.locked
            || free <= 0.
            || gross >= self.max_gross
            || gross >= leverage_cap * capital;
        Balance {
            capital,
            gross,
            free,
            cover,
            maintenance,
            open_above,
            leverage_cap,
            halt,
            joint_lock,
            local_lock,
        }
    }
}
impl Locks {
    pub(super) fn sample(
        &mut self,
        a: Account,
        used: Load,
        transfer: bool,
        fresh: bool,
        cold: bool,
    ) {
        let b = a.balance(used, Self::default());
        let recovered = b.cover > (a.open_above + 0.2).max(2.2) * b.maintenance;
        let room = b.gross <= b.capital * b.leverage_cap * (2.40 / 2.55);
        self.joint.sample(
            b.joint_lock || transfer || (cold && !recovered),
            recovered && !transfer,
            fresh,
        );
        self.local.sample(
            b.local_lock || (!a.buy_open && !a.sell_open) || (cold && !room),
            room && !transfer,
            fresh,
        );
    }
}

impl Frame {
    pub(super) fn current(&self, now: i64) -> bool {
        self.ts_us > 0
            && now >= self.ts_us
            && self.valid_until_us.is_none_or(|end| now <= end)
            && self.reconciled
    }

    pub(super) fn ready(&self, a: &Account, now: i64, limits: Limits) -> bool {
        a.ws_healthy
            && a.recovery_ready
            && (self.valid_until_us.is_none()
                || (limits.reconcile_ttl_us > 0
                    && now - a.reconciled_us <= limits.reconcile_ttl_us))
    }
    pub(super) fn fresh(&self, now: i64, limits: Limits) -> bool {
        self.current(now) && self.accounts.iter().all(|a| self.ready(a, now, limits))
    }
}
