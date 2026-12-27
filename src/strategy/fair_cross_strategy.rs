//! Fair Cross 的三所策略。复用既有 Strategy 回调和 OrderManager，只有单写者能提交预留。
//! 产出有版本的意图，不在策略内发布交易 IPC，也不在这里写磁盘或推 WebSocket。
mod execution;
mod hedge;
pub use hedge::{HedgeReview, HedgeTrigger};
mod pair;
mod policy;
pub use pair::{PairAction, PairDecision, INVENTORY_SKEW_BP};
mod query;
mod rate;
pub use rate::{Bucket, RateLimits, Throttle, VenueLimits};
mod reports;

use super::{Strategy, StrategyManager};
use crate::pre_trade::order_manager::{
    BinanceAccountMode, Order, OrderExecutionStatus, OrderManager, OrderQuantizedValue,
    OrderStatus, OrderType, Side, TradingVenue,
};
use anyhow::{ensure, Result};
use fair_cross::{
    decision::{Action, Key, LiveReview, Outcome, Policy, Reason, Role, Test, REASONS},
    lifecycle::{Ack, OrderLink},
    queue::QueueL1,
    sizing::{Decision, Frame, Plan, Portfolio, Purpose, Request, Ticket, ATOMS, BINANCE},
    Price, Top,
};
use order_common::{OrderUpdate, TradeEngineResponse, TradeUpdate};
use serde::{Deserialize, Serialize};
use signal_common::trade_signal::TradeSignal;
use std::{any::Any, cell::RefCell, collections::VecDeque, rc::Rc};

/// 仅限时试跑允许的首腿名义上限。普通生产组合仍由其盘前额度约束。
pub const TRIAL_MAX_ENTRY: f64 = 45.;
/// 单组内未达到 RX 可报量的净敞口预算。已可对冲的净仓仍按原策略立即处理。
pub const TRIAL_RESIDUAL: f64 = 5.;
#[derive(Debug, Default, Clone, Copy, Serialize)]
pub struct ResidualStats {
    pub budget: f64,
    pub rejected_checks: [u64; 2],
    pub carry_orders: [u64; 2],
    pub peak_waiting: f64,
    pub over_budget_checks: u64,
}
pub const VENUES: [TradingVenue; 3] = [
    TradingVenue::BitgetFutures,
    TradingVenue::GateFutures,
    TradingVenue::BinanceFutures,
];

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quote {
    pub top: Top,
    pub buy: f64,
    pub sell: f64,
}
impl Quote {
    fn level(self, s: i8) -> (f64, f64) {
        if s == 1 {
            (self.top.bid, self.top.bid_size)
        } else {
            (self.top.ask, self.top.ask_size)
        }
    }
    fn test(self, s: i8, bn: Self, x: &Shared, asset: usize, venue: usize) -> Test {
        let c = &x.book.spec(asset).expect("registered asset").contracts;
        Test::with_fees(
            s,
            if s == 1 { self.buy } else { self.sell },
            self.level(s).0,
            self.level(-s).0,
            bn.level(-s).0,
            [c[venue].maker_fee_bp, c[BINANCE].maker_fee_bp],
            c[venue].maker_buffer_bp,
        )
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    New,
    Live,
    Amending,
    Cancelling,
    Reconcile,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Intent {
    pub key: Key,
    pub price: f64,
    pub remaining: u32,
    pub sizing: Decision,
    pub pair: PairDecision,
    pub test: Option<Test>,
    pub queue: Option<QueueL1>,
    /// 复核净仓时的定价和风险证据，与挂单本身的 Test 分开记录。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hedge_review: Option<HedgeReview>,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct OrderView {
    pub id: i64,
    pub venue: usize,
    pub side: i8,
    pub stage: Stage,
    pub role: Role,
    pub price: f64,
    pub lots: u32,
    pub filled: u32,
    pub version: u32,
}

struct Working {
    id: i64,
    side: i8,
    stage: Stage,
    role: Role,
    link: OrderLink,
    pair: PairDecision,
    ticket: Ticket,
    desired: f64,
    sent_us: i64,
    next_query_us: i64,
    rate_deferred: bool,
    lots: u32,
    filled: u32,
    exchange_id: Option<i64>,
    queue: Option<QueueL1>,
}
impl Working {
    fn view(&self, venue: usize) -> OrderView {
        OrderView {
            id: self.id,
            venue,
            side: self.side,
            stage: self.stage,
            role: self.role,
            price: self.link.price(),
            lots: self.lots,
            filled: self.filled,
            version: self.link.version().number,
        }
    }
}

/// 限时联调借用同一策略。只约束新开和首腿改价，保护与撤回不受时间窗阻断。
#[derive(Debug, Clone, Copy)]
struct Trial {
    until_us: i64,
    max_entry: f64,
    live: bool,
    require_exit_grid: bool,
    draining: bool,
    // 只由成功采纳的独立账户快照推进。按每次决策的时钟检查，避免跨过边界再发首腿。
    renew_at_us: i64,
    grid_rejections: [u64; 2],
    residual: ResidualStats,
}
struct Shared {
    trial: Option<Trial>,
    book: Portfolio,
    orders: OrderManager,
    closed: VecDeque<reports::Terminal>,
    owners: Vec<Option<i32>>,
    lots_per_unit: Vec<u32>,
    intents: VecDeque<Intent>,
    limit: usize,
    seq: u64,
    run: u64,
    revision: u32,
    now: i64,
    stopped: bool,
    broken: bool,
    unresolved: usize,
    ack_us: i64,
    rates: [rate::Rates; 3],
    last_throttle: [Option<Throttle>; 3],
    blocked_count: [u64; 3],
}

impl Shared {
    fn advance(&mut self, t: i64) -> bool {
        if self.trial.is_some_and(|c| t >= c.until_us) {
            self.stopped = true;
        }
        if !self.book.advance(t) {
            self.broken = true;
            return false;
        }
        self.now = t;
        true
    }
    fn closing(&self) -> bool {
        self.stopped || self.trial.is_some_and(|t| t.draining)
    }
    fn renewal_risk(&self) -> bool {
        self.trial.is_some_and(|t| self.now >= t.renew_at_us)
    }
    fn locked(&self) -> bool {
        self.closing() || self.broken || self.unresolved > 0
    }
    fn room(&mut self) -> bool {
        if self.intents.len() >= self.limit || self.seq == u64::MAX {
            self.broken = true;
            return false;
        }
        true
    }
}

/// 每个 pre_trade 实例一份。所有标的共享同一账户、订单表和方向预算。
#[derive(Clone)]
pub struct FairPortfolio(Rc<RefCell<Shared>>);
impl FairPortfolio {
    pub fn new(plan: Plan, run: u64, revision: u32, ack_us: i64) -> Result<Self> {
        Self::with_limits(plan, run, revision, ack_us, RateLimits::reference()?)
    }
    pub fn with_limits(
        mut plan: Plan,
        run: u64,
        revision: u32,
        ack_us: i64,
        limits: RateLimits,
    ) -> Result<Self> {
        ensure!(
            run > 0 && revision > 0 && ack_us > 0,
            "invalid identity or timeouts"
        );
        let limit = plan.assets.len().saturating_mul(6).max(16);
        let owners = vec![None; plan.assets.len()];
        let lots_per_unit = plan
            .assets
            .iter_mut()
            .map(|a| a.prepare_execution_grid())
            .collect::<Result<Vec<_>>>()?;
        let book = Portfolio::new(plan)?;
        Ok(Self(Rc::new(RefCell::new(Shared {
            trial: None,
            book,
            owners,
            lots_per_unit,
            orders: OrderManager::new(Some(BinanceAccountMode::Unified)),
            closed: VecDeque::with_capacity(1024),
            intents: VecDeque::with_capacity(limit),
            limit,
            seq: 0,
            run,
            revision,
            now: 0,
            stopped: false,
            broken: false,
            unresolved: 0,
            ack_us,
            rates: limits.build()?,
            last_throttle: [None; 3],
            blocked_count: [0; 3],
        }))))
    }
    pub fn register(&self, mgr: &mut StrategyManager, asset: usize) -> Result<i32> {
        self.register_with(mgr, asset, StrategyManager::generate_strategy_id)
    }
    // 正式入口沿用进程唯一的 ID 分配线程。各个独立测试可使用确定的本地 ID。
    fn register_with(
        &self,
        mgr: &mut StrategyManager,
        asset: usize,
        next: impl FnOnce() -> i32,
    ) -> Result<i32> {
        let symbol = self
            .0
            .borrow()
            .book
            .spec(asset)
            .ok_or_else(|| anyhow::anyhow!("no such asset"))?
            .symbol
            .clone();
        ensure!(
            self.0.borrow().owners[asset].is_none() && !mgr.has_symbol(&symbol),
            "duplicate strategy owner"
        );
        let id = next();
        ensure!(!mgr.contains(id), "strategy id collision");
        mgr.insert(Box::new(FairCrossStrategy::new(
            id,
            asset,
            symbol,
            self.clone(),
        )));
        self.0.borrow_mut().owners[asset] = Some(id);
        Ok(id)
    }
    pub fn advance(&self, now: i64) -> bool {
        self.0.borrow_mut().advance(now)
    }
    pub fn reconcile(&self, now: i64, frame: Frame) -> bool {
        let mut x = self.0.borrow_mut();
        x.advance(now) && x.book.reconcile(frame)
    }
    /// WS 心跳只说明连接状态，不移动账户核验时钟。
    pub fn set_ws_health(&self, venue: usize, healthy: bool) -> bool {
        self.0.borrow_mut().book.set_ws_health(venue, healthy)
    }
    /// 必须在本次运行尚未报单时设定，不允许在线增加额度、延长到期或重新开闸。
    pub fn bound_trial(&self, until_us: i64, max_entry: f64) -> Result<()> {
        let mut x = self.0.borrow_mut();
        ensure!(
            x.trial.is_none()
                && !x.stopped
                && x.seq == 0
                && x.now < until_us
                && x.book.gross() == 0.
                && max_entry > 0.
                && max_entry <= TRIAL_MAX_ENTRY,
            "invalid trial bounds"
        );
        x.trial = Some(Trial {
            until_us,
            max_entry,
            live: false,
            require_exit_grid: false,
            draining: false,
            renew_at_us: i64::MAX,
            grid_rejections: [0; 2],
            residual: ResidualStats::default(),
        });
        Ok(())
    }
    /// 旧的逐格退出限制仅用于同窗回放对照。
    pub fn require_exit_grid(&self) -> Result<()> {
        let mut x = self.0.borrow_mut();
        ensure!(x.seq == 0 && !x.stopped, "trial already started");
        let b = x
            .trial
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing trial bounds"))?;
        ensure!(
            !b.require_exit_grid && b.residual.budget == 0.,
            "trial mode already set"
        );
        b.require_exit_grid = true;
        Ok(())
    }
    pub fn budget_residuals(&self, live: bool) -> Result<()> {
        let mut x = self.0.borrow_mut();
        ensure!(x.seq == 0 && !x.stopped, "trial already started");
        let mut b = x
            .trial
            .ok_or_else(|| anyhow::anyhow!("missing trial bounds"))?;
        ensure!(
            !b.require_exit_grid && b.residual.budget == 0.,
            "trial mode already set"
        );
        x.book.enable_residuals(TRIAL_RESIDUAL, b.max_entry)?;
        b.live = live;
        b.residual.budget = TRIAL_RESIDUAL;
        x.trial = Some(b);
        Ok(())
    }
    pub fn residual_stats(&self) -> ResidualStats {
        self.0
            .borrow()
            .trial
            .map_or_else(ResidualStats::default, |b| b.residual)
    }
    pub fn grid_rejections(&self) -> [u64; 2] {
        self.0.borrow().trial.map_or([0; 2], |b| b.grid_rejections)
    }
    /// 核账即将超期时先收回试单。只能由新的、空仓且覆盖本地成交的核验解除。
    pub fn drain_trial(&self) {
        if let Some(t) = self.0.borrow_mut().trial.as_mut() {
            t.draining = true;
        }
    }
    pub fn refresh_flat_trial(&self, now: i64, frame: Frame) -> bool {
        let mut x = self.0.borrow_mut();
        if x.trial.is_none()
            || x.book.gross() != 0.
            || x.orders.active_orders().next().is_some()
            || !frame.reconciled
            || frame.transfer_pending
            || frame
                .accounts
                .iter()
                .any(|a| a.maintenance != 0. || !a.zero_mm_verified || a.other_gross != 0.)
            || !x.advance(now)
            || !x.book.reconcile(frame)
        {
            return false;
        }
        if let Some(t) = x.trial.as_mut() {
            t.draining = false;
            t.renew_at_us = frame.valid_until_us.saturating_sub(30_000_000);
        }
        !x.locked()
    }
    /// 成交事实来自本地账本。独立账户快照只能复核同一组仓位，不得接管外部库存。
    pub fn position_atoms(&self, asset: usize) -> Option<[i64; 3]> {
        let x = self.0.borrow();
        let unit = x.book.spec(asset)?.base_atoms_per_lot;
        let [a, b, c] = x.book.positions(asset)?;
        Some([
            a.checked_mul(unit)?,
            b.checked_mul(unit)?,
            c.checked_mul(unit)?,
        ])
    }
    pub fn refresh_pair_trial(
        &self,
        now: i64,
        asset: usize,
        atoms: [i64; 3],
        frame: Frame,
    ) -> bool {
        if atoms[BINANCE] == 0
            || atoms.iter().map(|&v| i128::from(v)).sum::<i128>() != 0
            || (atoms[0] == 0) == (atoms[1] == 0)
            || self.position_atoms(asset) != Some(atoms)
        {
            return false;
        }
        let mut x = self.0.borrow_mut();
        if x.trial.is_none()
            || x.locked()
            || x.orders.active_orders().next().is_some()
            || !frame.reconciled
            || frame.transfer_pending
            || frame.fill_seq != x.book.fill_seq()
            || frame.accounts.iter().enumerate().any(|(i, a)| {
                a.other_gross != 0.
                    || (atoms[i] != 0) != (a.maintenance > 0.)
                    || (atoms[i] == 0) != a.zero_mm_verified
            })
            || !x.advance(now)
            || !x.book.reconcile(frame)
        {
            return false;
        }
        if x.locked() || x.book.hedge_risk_breached() {
            return false;
        }
        if let Some(t) = x.trial.as_mut() {
            t.renew_at_us = frame.valid_until_us.saturating_sub(30_000_000);
        }
        true
    }
    pub fn has_working(&self) -> bool {
        self.0.borrow().orders.active_orders().next().is_some()
    }
    pub fn stop(&self) {
        self.0.borrow_mut().stopped = true;
    }
    pub fn locked(&self) -> bool {
        let x = self.0.borrow();
        x.locked()
            || x.book
                .balances()
                .is_none_or(|b| b.iter().any(|a| a.joint_lock))
    }
    pub fn needs_reconciliation(&self) -> bool {
        let x = self.0.borrow();
        x.broken || x.unresolved > 0
    }
    /// 每所最近一次被拦截的尝试及累计次数，不创建订单 ID，不占用 Intent 队列。
    pub fn take_throttles(&self) -> ([Option<Throttle>; 3], [u64; 3]) {
        let mut x = self.0.borrow_mut();
        (std::mem::take(&mut x.last_throttle), x.blocked_count)
    }
    pub fn pop(&self) -> Option<Intent> {
        self.0.borrow_mut().intents.pop_front()
    }
    /// 每个盘前计划单位对应的记账格数。持仓、订单与 Intent 在内部统一使用整数格。
    pub fn lots_per_unit(&self, asset: usize) -> Option<u32> {
        self.0.borrow().lots_per_unit.get(asset).copied()
    }
    pub fn positions(&self, asset: usize) -> Option<[i64; 3]> {
        self.0.borrow().book.positions(asset)
    }
    pub fn gross(&self) -> f64 {
        self.0.borrow().book.gross()
    }
    pub fn fill_seq(&self) -> u64 {
        self.0.borrow().book.fill_seq()
    }
    pub fn order(&self, id: i64) -> Option<Order> {
        self.0.borrow().orders.get(id)
    }
}

pub struct FairCrossStrategy {
    id: i32,
    asset: usize,
    symbol: String,
    portfolio: FairPortfolio,
    // 每所只允许一个实际在途或存续订单，过渡期不把旧单当成已撤。
    slots: [Option<Working>; 3],
    quotes: [Option<Quote>; 3],
    counter: u32,
    favorable_mid: Option<(i8, f64)>,
    paired_cost: Option<hedge::EntryBound>,
    lost_queue: bool,
    last_ioc: [Option<i64>; 3],
    last_decision: [Option<Decision>; 3],
    last_fill_key: Option<Key>,
}
impl FairCrossStrategy {
    fn new(id: i32, asset: usize, symbol: String, portfolio: FairPortfolio) -> Self {
        Self {
            id,
            asset,
            symbol,
            portfolio,
            slots: Default::default(),
            quotes: [None; 3],
            counter: 0,
            favorable_mid: None,
            paired_cost: None,
            lost_queue: false,
            last_ioc: [None; 3],
            last_decision: [None; 3],
            last_fill_key: None,
        }
    }
    fn order_symbol(&self, v: usize) -> &str {
        if v == fair_cross::sizing::GATE {
            fair_cross::sizing::gate_order_symbol(&self.symbol)
        } else {
            &self.symbol
        }
    }
    pub fn last_sizing(&self) -> [Option<Decision>; 3] {
        self.last_decision
    }
    pub fn last_fill_key(&self) -> Option<Key> {
        self.last_fill_key
    }
    pub fn active_orders(&self) -> impl Iterator<Item = OrderView> + '_ {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(v, s)| s.as_ref().map(|o| o.view(v)))
    }
    /// 定价与策略同线程，直接传入已经叠加分所 Basis 和可用截面增量的价格。
    pub fn handle_price(&mut self, p: &Price) {
        let mut quotes = [None; 3];
        if p.status == "ok" {
            if let Some(center) = p.fair_price_100ms {
                quotes[BINANCE] = Some(Quote {
                    top: p.bn,
                    buy: center.fair,
                    sell: center.fair,
                });
                for (i, l) in [p.bitget, p.gate].into_iter().enumerate() {
                    if let Some(l) = l.filter(|l| l.status == "ok") {
                        if let (Some(top), Some(fair)) = (l.quote, l.fair_price) {
                            let [buy, sell] =
                                l.decision_fair.map_or([fair; 2], |a| a.map(|x| x.fair));
                            quotes[i] = Some(Quote { top, buy, sell });
                        }
                    }
                }
            }
        }
        // 模型预热或截面输入中断只影响 Maker。有效原生 BBO 仍可用于 IOC。
        let tops = [
            p.bitget.and_then(|l| l.quote),
            p.gate.and_then(|l| l.quote),
            Some(p.bn),
        ];
        self.refresh(p.decision_us, quotes, tops);
    }
    pub fn handle_quotes(&mut self, now: i64, quotes: [Option<Quote>; 3]) {
        self.refresh(now, quotes, quotes.map(|q| q.map(|q| q.top)));
    }
    fn refresh(&mut self, now: i64, quotes: [Option<Quote>; 3], tops: [Option<Top>; 3]) {
        let shared = self.portfolio.clone();
        let mut x = shared.0.borrow_mut();
        if !x.advance(now) {
            return;
        }
        let valid =
            quotes.map(|q| q.filter(|q| [q.buy, q.sell].iter().all(|v| v.is_finite() && *v > 0.)));
        self.quotes = if x.book.update_book(self.asset, tops) {
            valid
        } else {
            [None; 3]
        };
        self.evaluate(&mut x, true);
    }
}

impl Strategy for FairCrossStrategy {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn get_id(&self) -> i32 {
        self.id
    }
    fn is_active(&self) -> bool {
        true
    }
    fn symbol(&self) -> Option<&str> {
        Some(&self.symbol)
    }
    fn is_strategy_order(&self, id: i64) -> bool {
        self.slots.iter().flatten().any(|o| o.id == id)
    }
    // 与 MMOpen view 路径相同，使用类型化入口，旧双腿信号不能触发三所订单。
    fn handle_signal(&mut self, _signal: &TradeSignal) {}
    fn apply_order_update(&mut self, u: &dyn OrderUpdate) {
        self.on_update(u, false);
    }
    fn apply_order_amendment_result(&mut self, u: &dyn OrderUpdate) {
        self.on_update(u, true);
    }
    fn apply_live_order_query(&mut self, u: &dyn OrderUpdate, _advanced: bool) -> bool {
        self.on_update(u, true)
    }
    fn apply_trade_update(&mut self, _t: &dyn TradeUpdate) {}
    fn apply_trade_engine_response(&mut self, r: &dyn TradeEngineResponse) {
        self.on_transport(r);
    }
    fn record_order_query_not_found(&mut self, id: i64) {
        self.quarantine(id);
    }
    fn handle_period_clock(&mut self, now: i64) {
        let shared = self.portfolio.clone();
        let mut x = shared.0.borrow_mut();
        if x.advance(now) {
            self.evaluate(&mut x, false);
        }
    }
}

#[cfg(test)]
mod tests;
