//! 组合共享的 Order Sizing。只有策略单写者持有 Portfolio。
//! 冷端载入 Plan 并预分配。热端只处理定长数值，不访问文件、网络或展示服务。
mod account;
mod book;
mod fees;
mod grid;
pub use fees::{gate_canonical, gate_order_symbol, gate_symbol_matches, FeeSnapshot};
pub use grid::{PreHedgeBlock, PreHedgeSize, RxSmallIoc};
mod size;

pub use account::{Account, Balance, Frame, Native};
pub use book::{Portfolio, Ticket};
use serde::{Deserialize, Serialize};

pub const BITGET: usize = 0;
pub const GATE: usize = 1;
pub const BINANCE: usize = 2;
pub const ATOMS: i64 = 100_000_000;

fn research_maker_bp() -> f64 {
    crate::decision::MAKER_BP
}
fn research_buffer_bp() -> f64 {
    crate::decision::BUFFER_BP
}

fn research_taker_bp() -> f64 {
    1.75
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// 分配给本策略的资本硬上限，金额均按同一计价货币。
    pub capital: f64,
    pub leverage: f64,
    pub entry_buffer: f64,
    pub depth_fraction: f64,
    /// 未对冲方向名义及跨所 Basis 压力损失，各自占本金的上限。
    pub max_net_fraction: f64,
    /// 标的同方向所有在途首腿的共享上限。双挂不能翻倍。
    pub entry_fraction: f64,
    /// 每批最多使用连续 ERC 目标的比例，最后再向下取整。
    pub slice_fraction: f64,
    pub basis_loss_fraction: f64,
    pub exit_loss_fraction: f64,
    pub book_ttl_us: i64,
    /// 仅用于历史帧的覆盖检查。实时计划不发布此项，历史计划缺失时不接受快照。
    #[serde(default)]
    pub reconcile_ttl_us: i64,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Funding {
    pub next_us: i64,
    pub rate_bp: f64,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Contract {
    #[serde(default)]
    pub funding: Option<Funding>,
    pub enabled: bool,
    pub native_atoms_per_lot: i64,
    pub native_step_atoms: i64,
    pub min_lots: u32,
    pub max_order_lots: u32,
    pub max_inventory_lots: u32,
    pub min_notional: f64,
    /// 覆盖整张订单可能经过的保证金档位的边际上界。
    pub im_rate: f64,
    pub mm_rate: f64,
    pub loss_rate: f64,
    pub basis_stress_bp: f64,
    /// 退出滑点与费用的压力预算，独立于成交到下一次快照之间的预扣。
    pub exit_cost_bp: f64,
    /// 主动成交费，单位 bp。旧演练计划沿用研究假设，实盘须按账户、合约校准。
    #[serde(default = "research_taker_bp")]
    pub taker_fee_bp: f64,
    #[serde(default = "research_maker_bp")]
    pub maker_fee_bp: f64,
    /// 被动报价与经济退出的缓冲独立标定，不重复扣费。
    #[serde(default = "research_buffer_bp")]
    pub maker_buffer_bp: f64,
    #[serde(default = "research_buffer_bp")]
    pub ioc_buffer_bp: f64,
    pub buy_open: bool,
    pub sell_open: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instrument {
    pub symbol: String,
    /// 按合约、持仓方向核验的 RX 整仓 ReduceOnly 限价 IOC 能力。旧计划默认关闭。
    #[serde(default)]
    pub rx_small_ioc: RxSmallIoc,
    pub base_atoms_per_lot: i64,
    /// 盘前 ERC 数量（标的单位）以及同一批次的原组合 Gross 预算。
    pub base_quantity: f64,
    /// 盘前同向共同份数上限，按实际参与的场所和当日合约规格发布。
    pub unit_cap_lots: u32,
    pub reference_gross: f64,
    pub mark_floor: f64,
    pub max_gross_fraction: f64,
    /// 有方向净仓期间 Binance mid 从有利极值回吐的上限。缺省不启用，不借用滑点预算。
    #[serde(default)]
    pub max_giveback_bp: Option<f64>,
    pub valid_from_us: i64,
    pub valid_until_us: i64,
    pub initial_positions: [i64; 3],
    pub contracts: [Contract; 3],
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub limits: Limits,
    pub assets: Vec<Instrument>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Purpose {
    Entry,
    /// 在卫星所按对手一档 IOC，仍预留两腿开仓和 RX 深度。
    Sweep,
    /// 单一卫星父单的提前 RX PostOnly。单独审批，没有任何虚拟成交。
    PreHedge,
    Hedge,
    Protect,
    /// 对已经配平的一对库存，先以卫星所 ReduceOnly IOC 减仓，终态后按真实净量减 Binance。
    PairExit,
}

#[derive(Clone, Copy, Debug)]
pub struct Request {
    pub asset: usize,
    pub venue: usize,
    pub side: i8,
    pub purpose: Purpose,
    pub lots: u32,
    pub price: f64,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Limit {
    Requested,
    Invalid,
    StaleAccount,
    StaleBook,
    ExpiredPlan,
    Halt,
    JointLock,
    LocalLock,
    Direction,
    NoFlip,
    HedgeFirst,
    ResidualBudget,
    ConfirmedNet,
    RiskUnit,
    Slice,
    EntryBudget,
    Depth,
    OrderCap,
    Inventory,
    MinOrder,
    VenueGross,
    Leverage,
    InitialMargin,
    Maintenance,
    PortfolioGross,
    SymbolGross,
    NetExposure,
    Basis,
    ExitCost,
}

/// 拒绝时 lots=0。venue 使用固定顺序 Bitget / Gate / Binance，不能用定价 Venue::Spot。
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Decision {
    pub requested: u32,
    pub lots: u32,
    pub unit_lots: u32,
    pub entry_cap_lots: u32,
    pub slice_lots: u32,
    pub notional_per_lot: f64,
    pub position_lots: i64,
    pub portfolio_net_lots: i64,
    pub committed_lots: i64,
    pub base_atoms: i64,
    pub native_atoms: i64,
    pub reduce_only: bool,
    /// 本次确实使用了 RX 整仓 IOC 最低名义豁免，供下单校验及逐单归因。
    pub rx_small_ioc: bool,
    pub anchor_reduce_only: bool,
    pub limit: Limit,
    pub limited_at: Option<usize>,
    pub capital: f64,
    pub gross_before: f64,
    pub gross_after: f64,
    pub gross_limit: f64,
    pub depth_left: u32,
    pub frame_us: i64,
}

impl Decision {
    fn empty(requested: u32) -> Self {
        Self {
            requested,
            lots: 0,
            unit_lots: 0,
            entry_cap_lots: 0,
            slice_lots: 0,
            notional_per_lot: 0.,
            position_lots: 0,
            portfolio_net_lots: 0,
            committed_lots: 0,
            base_atoms: 0,
            native_atoms: 0,
            reduce_only: false,
            rx_small_ioc: false,
            anchor_reduce_only: false,
            limit: Limit::Invalid,
            limited_at: None,
            capital: 0.,
            gross_before: 0.,
            gross_after: 0.,
            gross_limit: 0.,
            depth_left: 0,
            frame_us: 0,
        }
    }
    fn reject(mut self, reason: Limit, venue: Option<usize>) -> Self {
        self.limit = reason;
        self.limited_at = venue;
        self.lots = 0;
        self.rx_small_ioc = false;
        self.base_atoms = 0;
        self.native_atoms = 0;
        self.gross_after = self.gross_before;
        self
    }
}

#[inline]
fn positive(x: f64) -> bool {
    x.is_finite() && x > 0.
}
#[inline]
fn nonnegative(x: f64) -> bool {
    x.is_finite() && x >= 0.
}
#[inline]
fn dir(side: i8) -> usize {
    usize::from(side < 0)
}
