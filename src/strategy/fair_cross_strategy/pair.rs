//! 同一交易方向内，先用费后信号决定值得占用多少库存，再交给共享账本审批。
//! 方向固定为卫星所方向。Binance 持相反头寸，未成交对冲不抵扣库存。
use super::*;

pub const INVENTORY_SKEW_BP: f64 = 3.;

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PairAction {
    Build,
    Unwind,
    HedgeOpen,
    HedgeClose,
    EmergencyReduce,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct PairDecision {
    pub action: PairAction,
    pub positions: [i64; 3],
    pub capacity: u32,
    pub occupied: u64,
    pub utilization: f64,
    pub funding_cost_bp: f64,
    pub required_bp: f64,
    pub signal_cap: u32,
    pub open_lock: OpenLock,
}

impl Shared {
    pub(super) fn pair_test(
        &self,
        asset: usize,
        v: usize,
        side: i8,
        q: Quote,
        bn: Quote,
        own: u32,
    ) -> (Test, PairDecision) {
        let mut test = q.test(side, bn, self, asset, v);
        let (positions, capacity, occupied) =
            self.book
                .pair_budget(asset, v, side, own, self.trial.map(|t| t.max_entry));
        let reducing = positions[v] * i64::from(side) < 0;
        let u = (occupied as f64 / f64::from(capacity.max(1))).min(1.);
        let mut meta = PairDecision {
            action: if reducing {
                PairAction::Unwind
            } else {
                PairAction::Build
            },
            positions,
            capacity,
            occupied,
            utilization: u,
            funding_cost_bp: 0.,
            required_bp: test.buffer_bp,
            signal_cap: 0,
            open_lock: self.risk.locks,
        };
        if v == BINANCE {
            meta.action = if reducing {
                PairAction::HedgeClose
            } else {
                PairAction::HedgeOpen
            };
            meta.signal_cap = positions
                .iter()
                .sum::<i64>()
                .unsigned_abs()
                .min(u64::from(u32::MAX)) as u32;
            return (test, meta);
        }
        let c = &self.book.spec(asset).expect("registered asset").contracts;
        let end = self
            .trial
            .map_or(self.now.saturating_add(900_000_000), |t| t.until_us);
        // 只计预计持有窗口内的下一次结算。正费率多头支付。未入账的应收不能扩大额度。
        let due = |i: usize| {
            c[i].funding
                .filter(|f| f.next_us > self.now && f.next_us <= end)
                .map_or(0., |f| f.rate_bp)
        };
        meta.funding_cost_bp = f64::from(side) * (due(v) - due(BINANCE));
        let base = test.buffer_bp;
        let invalid = [v, BINANCE]
            .iter()
            .any(|&i| c[i].funding.is_some_and(|f| f.next_us <= self.now));
        if reducing {
            // 同一卫星所反向成交，后续只减 RX。不能以减仓为由反开或跨所换腿。
            meta.required_bp = (base * (1. - u) + meta.funding_cost_bp.min(0.)).max(0.);
            if positions[BINANCE] * i64::from(side) > 0 {
                meta.signal_cap = positions[v].abs().min(positions[BINANCE].abs()) as u32;
            }
        } else if !invalid && !meta.open_lock.blocked() && positions[BINANCE] * i64::from(side) <= 0
        {
            let floor = base + meta.funding_cost_bp.max(0.);
            meta.required_bp = floor + INVENTORY_SKEW_BP * u * u;
            // 第 j 个整数格的门槛按加仓前 j-1 格算，严格大于才给额度。
            let excess = (test.local_bp.min(test.hedge_bp) - floor).max(0.);
            let target = inventory_target(capacity, excess);
            meta.signal_cap = target.saturating_sub(occupied) as u32;
        }
        test.buffer_bp = meta.required_bp;
        test = test.at_price(side, test.touch);
        if meta.signal_cap == 0 && test.allowed() {
            test.failed |= Reason::RiskStop.bit();
        }
        (test, meta)
    }
}

fn inventory_target(capacity: u32, excess_bp: f64) -> u64 {
    // 接近整数时消除 sqrt 反解的浮点尾差。相等门槛不能多批一格。
    let target = f64::from(capacity) * (excess_bp / INVENTORY_SKEW_BP).sqrt().min(1.);
    (target - 8. * f64::EPSILON * target).ceil() as u64
}

#[test]
fn exact_marginal_edge_does_not_grant_an_extra_lot() {
    assert_eq!(inventory_target(40, 2.18 - (0.4 + 0.7)), 24);
    assert_eq!(inventory_target(40, 2.180001 - (0.4 + 0.7)), 25);
    assert_eq!(inventory_target(40, 0.), 0);
    assert_eq!(inventory_target(40, 3.), 40);
}
