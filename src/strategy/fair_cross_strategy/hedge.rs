//! 方向敞口的退出信号。滚动价格只作用于本次决策，完全不读取订单年龄。
use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HedgeTrigger {
    Passive,
    ImmediateRx,
    PairEdge,
    NoExecutableIoc,
    AdverseFair,
    Giveback,
    PortfolioRisk,
    ResidualBudget,
    Stopped,
    NoBook,
    NoFair,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct HedgeReview {
    pub side: i8,
    pub trigger: HedgeTrigger,
    pub binance_fair: Option<f64>,
    /// 仅估值剩余等待风险，不触发主动吃单。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting: Option<fair_cross::discovery::WaitingCost>,
    pub binance_cross: Option<f64>,
    pub binance_taker_bp: f64,
    pub exit_edge_bp: Option<f64>,
    pub pair_edge_bp: Option<f64>,
    pub buffer_bp: f64,
    pub giveback_bp: Option<f64>,
    pub max_giveback_bp: Option<f64>,
}

#[derive(Clone, Copy)]
pub(super) struct EntryBound {
    venue: usize,
    side: i8,
    price: f64,
    funding_bp: f64,
}
impl EntryBound {
    pub(super) fn merge(
        old: Option<Self>,
        venue: usize,
        side: i8,
        price: f64,
        funding_bp: f64,
    ) -> Option<Self> {
        if venue >= BINANCE || !price.is_finite() || price <= 0. {
            return None;
        }
        let mut next = Self {
            venue,
            side,
            price,
            funding_bp,
        };
        if let Some(prev) = old {
            if prev.venue != venue || prev.side != side {
                return None;
            }
            next.funding_bp = funding_bp.max(prev.funding_bp);
            next.price = if side > 0 {
                price.max(prev.price)
            } else {
                price.min(prev.price)
            };
        }
        Some(next)
    }
    // 卫星委托限价为保守成交边界。按同一方向的分所定价差折回中心价格。
    fn edge(self, cross: f64, basis: f64, maker: f64, taker: f64) -> f64 {
        f64::from(self.side) * 1e4 * (cross + basis - self.price) / self.price
            - maker
            - taker * cross / self.price
            - self.funding_bp
    }
}
impl HedgeReview {
    pub(super) fn emergency(self) -> bool {
        matches!(
            self.trigger,
            HedgeTrigger::PortfolioRisk
                | HedgeTrigger::ResidualBudget
                | HedgeTrigger::NoFair
                | HedgeTrigger::Stopped
        )
    }
    pub(super) fn reason(self) -> Option<Reason> {
        match self.trigger {
            HedgeTrigger::Passive | HedgeTrigger::NoExecutableIoc => None,
            HedgeTrigger::AdverseFair => Some(Reason::FairReversed),
            HedgeTrigger::PairEdge | HedgeTrigger::ImmediateRx => Some(Reason::ProtectiveIoc),
            HedgeTrigger::NoBook => Some(Reason::FeedGap),
            HedgeTrigger::NoFair => Some(Reason::PriceUnavailable),
            _ => Some(Reason::RiskStop),
        }
    }

    /// 信号退出必须在实际目标所也有费后优势。硬风控不以盈利为前提。
    pub(super) fn accepts(
        self,
        quote: Option<Quote>,
        price: f64,
        fee: f64,
        buffer_bp: f64,
    ) -> bool {
        if self.trigger != HedgeTrigger::AdverseFair {
            return true;
        }
        quote.is_some_and(|q| exit_edge(self.side, q.fair(self.side), price, fee) > buffer_bp)
    }
}

impl Quote {
    pub(super) fn fair(self, side: i8) -> f64 {
        if side == 1 {
            self.buy
        } else {
            self.sell
        }
    }
}

pub(super) fn net_price(side: i8, price: f64, fee_bp: f64) -> f64 {
    price * (1. + f64::from(side) * fee_bp * 1e-4)
}

fn exit_edge(side: i8, fair: f64, price: f64, fee_bp: f64) -> f64 {
    f64::from(side) * 1e4 * (fair - net_price(side, price, fee_bp)) / fair
}

impl FairCrossStrategy {
    /// 发撤前试算和终态后选路使用同一份对手价、费率和源时间规则。
    pub(super) fn ioc_price(
        &self,
        x: &Shared,
        v: usize,
        review: HedgeReview,
    ) -> Option<(f64, f64)> {
        let top = x.book.execution_top(self.asset, v)?;
        if self.last_ioc[v].is_some_and(|ts| top.source_us <= ts) {
            return None;
        }
        let price = if review.side == 1 { top.ask } else { top.bid };
        let contract = &x.book.spec(self.asset)?.contracts[v];
        let fee = contract.taker_fee_bp;
        review
            .accepts(self.quotes[v], price, fee, contract.ioc_buffer_bp)
            .then(|| (price, net_price(review.side, price, fee)))
    }

    pub(super) fn review_exposure(&mut self, x: &mut Shared, net: i64) -> Option<HedgeReview> {
        if net == 0 {
            self.favorable_mid = None;
            self.paired_cost = None;
            self.lost_queue = false;
            if !(x.stopped && x.trial.is_some()) {
                self.last_ioc = [None; 3];
            }
            return None;
        }
        let side = -net.signum() as i8;
        let spec = x.book.spec(self.asset).expect("registered asset");
        let fee = spec.contracts[BINANCE].taker_fee_bp;
        let buffer_bp = spec.contracts[BINANCE].ioc_buffer_bp;
        let top = x.book.execution_top(self.asset, BINANCE);
        let fair = top.and(self.quotes[BINANCE]).map(|q| q.fair(side));
        let cross = top.map(|b| if side == 1 { b.ask } else { b.bid });
        let edge = fair.zip(cross).map(|(f, p)| exit_edge(side, f, p, fee));
        // 同方向加减仓、改价和撤成均不重置有利极值。归零或翻向后重新起算。
        let giveback = top.map(|b| {
            let mid = (b.ask + b.bid) * 0.5;
            let best = match self.favorable_mid {
                Some((-1, m)) if side == -1 => m.max(mid),
                Some((1, m)) if side == 1 => m.min(mid),
                _ => mid,
            };
            self.favorable_mid = Some((side, best));
            1e4 * f64::from(side) * (mid - best) / mid
        });
        // RX 独立尾仓也可能来自 IOC 部分成交。只有当前确实能整仓只减时才跳过尾量等待。
        let small_close = spec.rx_small_ioc.allows(-side)
            && x.book.positions(self.asset) == Some([0, 0, net])
            && cross.is_some_and(|price| {
                let Ok(lots) = u32::try_from(net.unsigned_abs()) else {
                    return false;
                };
                spec.minimum_order(BINANCE, price).is_none_or(|n| lots < n)
                    && x.book
                        .preview(Request {
                            asset: self.asset,
                            venue: BINANCE,
                            side,
                            purpose: Purpose::Protect,
                            price,
                            lots,
                        })
                        .rx_small_ioc
            });
        // 只统计无法直接报 RX 的净量。可报的常规成交立即交给对冲，不与尾量混记。
        let mut residual_breach = false;
        if let (Some(t), Some(b)) = (&mut x.trial, top) {
            let maker = if side == 1 { b.bid } else { b.ask };
            if t.residual.budget > 0.
                && !small_close
                && spec
                    .minimum_order(BINANCE, maker)
                    .is_some_and(|m| net.unsigned_abs() < u64::from(m))
            {
                let high = (0..BINANCE)
                    .filter(|&v| x.book.positions(self.asset).is_some_and(|pos| pos[v] != 0))
                    .filter_map(|v| x.book.execution_top(self.asset, v))
                    .fold(b.ask, |high, q| high.max(q.ask));
                let amount = net.unsigned_abs() as f64 * spec.base_atoms_per_lot as f64
                    / ATOMS as f64
                    * high;
                if amount > t.residual.budget {
                    residual_breach = true;
                    t.residual.over_budget_checks += 1;
                } else {
                    t.residual.peak_waiting = t.residual.peak_waiting.max(amount);
                }
            }
        }
        let pair_edge = self.paired_cost.and_then(|e| {
            if e.side != -side {
                return None;
            }
            let anchor = self.quotes[BINANCE]?;
            x.book.execution_top(self.asset, e.venue)?;
            let local = self.quotes[e.venue]?;
            let basis = local.fair(e.side) - anchor.fair(e.side);
            Some(e.edge(cross?, basis, spec.contracts[e.venue].maker_fee_bp, fee))
        });
        if top.is_none()
            && self.slots[BINANCE]
                .as_ref()
                .is_some_and(|o| o.role == Role::Hedge)
        {
            self.lost_queue = true;
        }
        let trigger = if x.stopped {
            HedgeTrigger::Stopped
        } else if residual_breach {
            HedgeTrigger::ResidualBudget
        } else if x.book.hedge_risk_breached() {
            HedgeTrigger::PortfolioRisk
        } else if top.is_none() {
            HedgeTrigger::NoBook
        } else if self.force_rx || small_close {
            HedgeTrigger::ImmediateRx
        } else if fair.is_none() {
            HedgeTrigger::NoFair
        } else if self.lost_queue && pair_edge.is_some_and(|p| p > buffer_bp) {
            HedgeTrigger::PairEdge
        } else if giveback
            .zip(spec.max_giveback_bp)
            .is_some_and(|(g, cap)| g >= cap)
        {
            HedgeTrigger::Giveback
        } else if edge.is_some_and(|v| v > buffer_bp) {
            HedgeTrigger::AdverseFair
        } else {
            HedgeTrigger::Passive
        };
        let mut review = HedgeReview {
            side,
            trigger,
            binance_fair: fair,
            waiting: self.paired_cost.filter(|e| e.side == -side).and_then(|e| {
                x.models.as_ref()?.discovery[self.asset][e.venue]?.cost(x.now, e.side)
            }),
            binance_cross: cross,
            binance_taker_bp: fee,
            exit_edge_bp: edge,
            pair_edge_bp: pair_edge,
            buffer_bp,
            giveback_bp: giveback,
            max_giveback_bp: spec.max_giveback_bp,
        };
        // 纯经济信号没有可行的 IOC 路线时，不丢掉仍合规的 Maker 队列。
        // 交易权限、深度和原生步长必须能同时满足。硬风控仍优先撤回。
        if !review.emergency()
            && review.reason().is_some()
            && trigger != HedgeTrigger::NoBook
            && !x.rx_hedge_allowed(self.asset, side)
        {
            review.trigger = HedgeTrigger::NoExecutableIoc;
            return Some(review);
        }
        if matches!(trigger, HedgeTrigger::AdverseFair | HedgeTrigger::PairEdge)
            && !{
                let v = BINANCE;
                self.ioc_price(x, v, review).is_some_and(|(price, _)| {
                    x.book.can_protect_after_cancels(Request {
                        asset: self.asset,
                        venue: v,
                        side,
                        purpose: Purpose::Protect,
                        price,
                        lots: net.unsigned_abs().min(u32::MAX as u64) as u32,
                    }) && x.permitted(
                        self.asset,
                        v,
                        Action::Place,
                        Role::Protect,
                        None,
                        review.reason().unwrap().bit() | Reason::ProtectiveIoc.bit(),
                    )
                })
            }
        {
            review.trigger = HedgeTrigger::NoExecutableIoc;
        }
        Some(review)
    }
}

#[test]
fn gross_premium_is_not_a_capturable_edge() {
    let sell = EntryBound::merge(None, 0, -1, 37.129, 0.).unwrap();
    assert!(sell.edge(37.02, 0., -0.5, 0.88) > 28.);
    assert!(sell.edge(37.02, 0.10983, -0.5, 0.88) < -0.5);
    let buy = EntryBound::merge(None, 1, 1, 99.9, 0.).unwrap();
    assert!(buy.edge(100., 0., 0., 1.) > 8.);
    assert_eq!(
        EntryBound::merge(Some(buy), 1, 1, 99.92, 0.).unwrap().price,
        99.92
    );
}
