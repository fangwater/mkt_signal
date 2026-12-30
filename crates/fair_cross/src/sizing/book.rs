use super::{account::Locks, *};
use crate::Top;
use anyhow::{ensure, Result};

// 各标的汇总先向上取整到 1e-6 计价单位，再增减整数，防止反复撤挂累积浮点误差。
#[derive(Default, Clone, Copy, Debug, PartialEq)]
pub(super) struct Load {
    gross: i128,
    im: i128,
    mm: i128,
    loss: i128,
    basis: i128,
    exit: i128,
    net: i128,
}
fn money(x: f64) -> i128 {
    (x * 1e6).ceil() as i128
}
impl Load {
    pub fn gross(self) -> f64 {
        self.gross as f64 / 1e6
    }
    pub fn im(self) -> f64 {
        self.im as f64 / 1e6
    }
    pub fn mm(self) -> f64 {
        self.mm as f64 / 1e6
    }
    pub fn loss(self) -> f64 {
        self.loss as f64 / 1e6
    }
    pub fn basis(self) -> f64 {
        self.basis as f64 / 1e6
    }
    pub fn exit(self) -> f64 {
        self.exit as f64 / 1e6
    }
    pub fn net(self) -> f64 {
        self.net as f64 / 1e6
    }
    pub fn replace(&mut self, old: Self, new: Self) {
        self.gross += new.gross - old.gross;
        self.im += new.im - old.im;
        self.mm += new.mm - old.mm;
        self.loss += new.loss - old.loss;
        self.basis += new.basis - old.basis;
        self.exit += new.exit - old.exit;
        self.net += new.net - old.net;
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Inventory {
    pub pos: [i64; 3],
    pub working: [[i64; 2]; 3],
}
impl Inventory {
    pub fn net(self) -> i64 {
        self.pos.iter().sum()
    }
    pub fn pending(self, v: usize, s: i8) -> i64 {
        let actual = self.working[v][dir(s)];
        if v != BINANCE {
            return actual;
        }
        // 真实 Binance 对冲单和已预留的承接是同一风险的两个端点。
        let need =
            self.working[BITGET][dir(-s)] + self.working[GATE][dir(-s)] - i64::from(s) * self.net();
        actual.max(need)
    }
    pub fn worst(self, v: usize) -> i64 {
        (self.pos[v] + self.pending(v, 1)).max(-self.pos[v] + self.pending(v, -1))
    }
    pub fn outstanding(self, s: i8) -> i64 {
        self.working.iter().map(|row| row[dir(s)]).sum()
    }
    pub fn add(&mut self, r: Request, n: i64) {
        self.working[r.venue][dir(r.side)] += n;
    }
}

pub(super) struct Asset {
    pub spec: Instrument,
    pub book: [Option<Top>; 3],
    watermarks: [i64; 3],
    funding_us: [i64; 3],
    pub inv: Inventory,
    pub price: f64,
    pub used: [Load; 3],
}
impl Asset {
    pub fn per_lot(&self) -> f64 {
        self.price * self.spec.base_atoms_per_lot as f64 / ATOMS as f64
    }
    pub fn exposure(&self, inv: Inventory) -> [Load; 3] {
        let one = self.per_lot();
        let mut load = std::array::from_fn(|v| {
            let c = self.spec.contracts[v];
            let worst = inv.worst(v);
            let gross = worst as f64 * one;
            let extra = (worst - inv.pos[v].abs()) as f64 * one;
            let turnover = (inv.pending(v, 1) + inv.pending(v, -1)) as f64 * one;
            Load {
                gross: money(gross),
                im: money(extra * c.im_rate),
                mm: money(extra * c.mm_rate),
                loss: money(turnover * c.loss_rate),
                basis: money(gross * c.basis_stress_bp * 1e-4),
                exit: money(gross * c.exit_cost_bp * 1e-4),
                net: 0,
            }
        });
        // 只在一处记录标的方向压力。未成交的对冲不能降低它。
        let worst = (inv.net() + inv.outstanding(1)).max(-inv.net() + inv.outstanding(-1));
        load[BINANCE].net = money(worst as f64 * one);
        load
    }
    fn sync(&mut self, total: &mut [Load; 3]) {
        let next = self.exposure(self.inv);
        for v in 0..3 {
            total[v].replace(self.used[v], next[v]);
        }
        self.used = next;
    }
}

/// 一张真实意图对应一个不可复制的预留。发撤、改单、ACK 均不释放它。
#[derive(Debug)]
#[must_use]
pub struct Ticket {
    pub(super) book_id: u64,
    pub(super) request: Request,
    pub(super) filled: u32,
    pub(super) terminal: bool,
    pub(super) reduce_only: bool,
    pub(super) anchor_reduce_only: bool,
}

// 仅构造时取一次进程内编号，委托回报不能跨账本扣减。热路径只有普通整数比较。
static NEXT_BOOK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

// WS 运行状态独立于账户业务时钟。断开后必须用重连后的完整核验消除缺口。
#[derive(Clone, Copy, PartialEq)]
enum Stream {
    Healthy,
    Down,
    VerifyFrom(i64),
}

pub struct Portfolio {
    /// 仅单组限额试跑启用。按同一币种计价，包含方向余量上限和整组首腿上限。
    pub(super) residual: Option<(f64, f64)>,
    pub(super) id: u64,
    pub(super) limits: Limits,
    pub(super) assets: Vec<Asset>,
    pub(super) total: [Load; 3],
    pub(super) locks: [Locks; 3],
    pub(super) frame: Option<Frame>,
    pub(super) now: i64,
    pub(super) gap: bool,
    streams: [Stream; 3],
    /// 成交已确认但尚未进入新的账户快照，保守累计边际成本。
    spent: [Load; 3],
    fill_seq: u64,
    last_fill_us: [i64; 3],
}

impl Portfolio {
    pub fn new(plan: Plan) -> Result<Self> {
        let l = plan.limits;
        ensure!(
            positive(l.capital)
                && positive(l.leverage)
                && l.leverage <= 3.
                && (0.0..1.).contains(&l.entry_buffer)
                && positive(l.depth_fraction)
                && l.depth_fraction <= 1.
                && positive(l.max_net_fraction)
                && positive(l.entry_fraction)
                && l.entry_fraction <= 1.
                && positive(l.slice_fraction)
                && l.slice_fraction <= 1.
                && positive(l.basis_loss_fraction)
                && positive(l.exit_loss_fraction)
                && l.reconcile_ttl_us >= 0
                && (1..=crate::MAX_AGE).contains(&l.book_ttl_us),
            "invalid allocation, risk budgets or freshness"
        );
        ensure!(
            !plan.assets.is_empty() && plan.assets.len() <= u16::MAX as usize,
            "invalid asset count"
        );
        let mut assets: Vec<Asset> = Vec::with_capacity(plan.assets.len());
        let mut total = [Load::default(); 3];
        for s in plan.assets {
            ensure!(
                !s.symbol.is_empty()
                    && !assets.iter().any(|a| a.spec.symbol == s.symbol
                        || (a.spec.contracts[GATE].enabled
                            && s.contracts[GATE].enabled
                            && gate_order_symbol(&a.spec.symbol) == gate_order_symbol(&s.symbol)))
                    && s.valid_from_us > 0
                    && s.valid_from_us < s.valid_until_us
                    && s.base_atoms_per_lot > 0
                    && positive(s.reference_gross)
                    && positive(s.base_quantity)
                    && positive(s.base_quantity * (l.capital * l.leverage / s.reference_gross))
                    && s.mark_floor * s.base_atoms_per_lot as f64 >= 1e-6
                    && s.unit_cap_lots > 0
                    && positive(s.max_gross_fraction)
                    && s.max_giveback_bp.is_none_or(|x| positive(x) && x < 1e4)
                    && positive(s.mark_floor)
                    && s.mark_floor * s.base_atoms_per_lot as f64 / ATOMS as f64 <= 1e12
                    && s.contracts[BINANCE].enabled
                    && s.contracts[..2].iter().any(|c| c.enabled),
                "missing anchor, duplicate symbol or invalid size plan for {}",
                s.symbol
            );
            for (v, c) in s.contracts.iter().enumerate() {
                ensure!(
                    s.initial_positions[v].unsigned_abs() <= u32::MAX as u64
                        && (c.enabled || s.initial_positions[v] == 0)
                        && c.native_atoms_per_lot > 0
                        && c.native_step_atoms > 0
                        && (c.native_atoms_per_lot % c.native_step_atoms == 0
                            || (c.native_step_atoms % c.native_atoms_per_lot == 0
                                && c.native_step_atoms / c.native_atoms_per_lot
                                    <= i64::from(u32::MAX)
                                && s.initial_positions[v] % i64::from(c.step_lots()) == 0))
                        && c.min_lots > 0
                        && c.min_lots <= c.max_order_lots
                        && c.max_inventory_lots > 0
                        && s.base_atoms_per_lot.max(c.native_atoms_per_lot)
                            <= ((1_i64 << 53) - 1) / i64::from(c.max_order_lots)
                        && nonnegative(c.min_notional)
                        && c.funding
                            .is_none_or(|f| f.next_us > 0 && f.rate_bp.abs() < 1e4)
                        && positive(c.mm_rate)
                        && c.im_rate >= c.mm_rate
                        && c.im_rate <= 1.
                        && (0.0..=1.).contains(&c.loss_rate)
                        && (0.0..=10000.).contains(&c.basis_stress_bp)
                        && (0.0..1e4).contains(&c.taker_fee_bp)
                        && c.maker_fee_bp.abs() < 1e4
                        && (0.0..1e4).contains(&c.maker_buffer_bp)
                        && (0.0..1e4).contains(&c.ioc_buffer_bp)
                        && positive(c.exit_cost_bp)
                        && c.exit_cost_bp <= 10000.
                        && (v == BINANCE || !c.enabled || c.basis_stress_bp > 0.),
                    "invalid quantity or margin envelope on {} venue {}",
                    s.symbol,
                    v
                );
            }
            let mut a = Asset {
                price: s.mark_floor,
                inv: Inventory {
                    pos: s.initial_positions,
                    ..Default::default()
                },
                spec: s,
                book: [None; 3],
                watermarks: [0; 3],
                funding_us: [0; 3],
                used: [Load::default(); 3],
            };
            a.sync(&mut total);
            assets.push(a);
        }
        Ok(Self {
            residual: None,
            id: NEXT_BOOK.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            limits: l,
            assets,
            total,
            frame: None,
            now: 0,
            locks: Default::default(),
            gap: true,
            streams: [Stream::Healthy; 3],
            spent: Default::default(),
            fill_seq: 0,
            last_fill_us: [0; 3],
        })
    }
    // 同一轮拆单用同一基准，价格压力和待成成本在投影处扣，不能再参与第二腿的缩放。
    pub(super) fn reference_capital(&self, f: &Frame) -> f64 {
        f.accounts
            .iter()
            .enumerate()
            .map(|(v, a)| {
                a.equity.min(a.collateral) - a.stress - a.extra_debit - self.spent[v].loss()
            })
            .sum::<f64>()
            .clamp(0., self.limits.capital)
    }
    pub fn fill_seq(&self) -> u64 {
        self.fill_seq
    }
    pub fn enable_residuals(&mut self, cap: f64, entry: f64) -> Result<()> {
        ensure!(
            self.residual.is_none()
                && self.fill_seq == 0
                && self.gross() == 0.
                && positive(cap)
                && positive(entry)
                && cap < entry,
            "invalid residual limits"
        );
        self.residual = Some((cap, entry));
        Ok(())
    }

    /// 只允许单一卫星所、原方向、尚不足 RX 一笔 Maker 的净仓继续积累。
    /// 未决委托、信号、额度和组合约束仍由 quote 在试算和预留时各检查一次。
    pub fn accumulating(&self, asset: usize) -> Option<(usize, i8)> {
        let (cap, _) = self.residual?;
        let a = self.assets.get(asset)?;
        let net = a.inv.net();
        let v = (0..BINANCE).find(|&v| a.inv.pos[v] != 0 && a.inv.pos[v] == net)?;
        if a.inv.pos[BINANCE] != 0 {
            return None;
        }
        let top = self.execution_top(asset, BINANCE)?;
        let local = self.execution_top(asset, v)?;
        let px = if net > 0 { top.ask } else { top.bid };
        (net.unsigned_abs() < u64::from(a.spec.minimum_order(BINANCE, px)?)
            && a.spec.residual_bound(v, local, top)? <= cap)
            .then_some((v, net.signum() as i8))
    }
    pub fn positions(&self, asset: usize) -> Option<[i64; 3]> {
        self.assets.get(asset).map(|a| a.inv.pos)
    }
    pub fn spec(&self, asset: usize) -> Option<&Instrument> {
        self.assets.get(asset).map(|a| &a.spec)
    }
    /// 单写者按标的和交易所接收费率。返回 None 表示拒绝，Some(true) 表示需复核。
    /// 仅改资金费和结算时钟，不推进盘口、不修改账户风险状态。
    pub fn update_funding(
        &mut self,
        asset: usize,
        venue: usize,
        at: i64,
        source_us: i64,
        next: Funding,
    ) -> Option<bool> {
        let a = self.assets.get_mut(asset)?;
        let c = a.spec.contracts.get_mut(venue)?;
        if !c.enabled
            || at < self.now
            || source_us <= a.funding_us[venue]
            || source_us > at
            || next.next_us <= at
            || next.next_us - at > crate::DAY_US
            || !next.rate_bp.is_finite()
            || next.rate_bp.abs() >= 10_000.
            || c.funding
                .is_some_and(|old| old.next_us <= at && source_us < old.next_us)
        {
            return None;
        }
        let changed = c
            .funding
            .is_none_or(|f| f.next_us != next.next_us || f.rate_bp != next.rate_bp);
        a.funding_us[venue] = source_us;
        c.funding = Some(next);
        Some(changed)
    }
    pub fn gross(&self) -> f64 {
        self.total.iter().map(|l| l.gross()).sum::<f64>()
            + self
                .frame
                .map_or(0., |f| f.accounts.iter().map(|a| a.other_gross).sum())
    }
    pub fn balances(&self) -> Option<[Balance; 3]> {
        self.frame
            .filter(|f| !self.gap && f.fresh(self.now, self.limits))
            .map(|f| std::array::from_fn(|v| f.accounts[v].balance(self.total[v], self.locks[v])))
    }
    /// 已确认敞口还能否继续等待。按存量及所有可能成交的订单复核组合预算。
    /// 仅触发策略减险，不能替代 reserve 对实际 IOC 的审批。
    pub fn hedge_risk_breached(&self) -> bool {
        let Some(b) = self.balances() else {
            return true;
        };
        let l = self.limits;
        let capital = l.capital.min(b.iter().map(|a| a.capital).sum::<f64>());
        b.iter().any(|a| a.joint_lock)
            || self.total[BINANCE].net() > l.max_net_fraction * capital
            || b.iter().map(|a| a.gross).sum::<f64>() >= l.leverage * capital
            || self.total.iter().map(|x| x.basis()).sum::<f64>() > l.basis_loss_fraction * capital
            || self.total.iter().map(|x| x.exit()).sum::<f64>() > l.exit_loss_fraction * capital
    }
    fn require_check(&self, venue: usize) -> Stream {
        // 以缺口出现时已知的核验为界。重连以后重复心跳或回补中的中间帧不推迟这个界限。
        let last = self
            .frame
            .as_ref()
            .map_or(0, |f| f.accounts[venue].reconciled_us);
        Stream::VerifyFrom(self.now.max(last.saturating_add(1)))
    }
    fn invalidate(&mut self) {
        self.gap = true;
        for v in 0..3 {
            if self.streams[v] != Stream::Down {
                self.streams[v] = self.require_check(v);
            }
        }
    }
    /// 先 advance，再投递已有 WS 连接状态。连续健康事件不延长核账、清空预扣或解除锁定。
    pub fn set_ws_health(&mut self, venue: usize, healthy: bool) -> bool {
        if venue >= 3 || self.now <= 0 {
            return false;
        }
        if !healthy {
            self.streams[venue] = Stream::Down;
            self.gap = true;
        } else if self.streams[venue] == Stream::Down {
            self.streams[venue] = self.require_check(venue);
        }
        true
    }
    /// 组合不完整时，仅供本所已确认的减仓预检。仍须检查方向、数量与交易权限。
    pub fn account_trusted(&self, venue: usize) -> bool {
        venue < 3
            && self.streams[venue] == Stream::Healthy
            && self.frame.as_ref().is_some_and(|f| {
                f.current(self.now) && f.ready(&f.accounts[venue], self.now, self.limits)
            })
    }
    /// 传入本地决策时钟（µs），包括没有新行情的定时复核和私报。
    pub fn advance(&mut self, now: i64) -> bool {
        if now <= 0 || now < self.now {
            self.invalidate();
            return false;
        }
        self.now = now;
        true
    }
    /// 新快照的 IM、MM、可用余额包含已确认仓位和其他业务，剔除本模块未决委托冻结。
    pub fn reconcile(&mut self, f: Frame) -> bool {
        let old = self.frame.as_ref();
        if !f.current(self.now)
            || f.fill_seq != self.fill_seq
            || old.is_some_and(|p| p.ts_us > f.ts_us || (p.ts_us == f.ts_us && *p != f))
            || f.accounts.iter().enumerate().any(|(v, a)| {
                a.ts_us < self.last_fill_us[v]
                    || !a.valid(v, f.ts_us)
                    || old.is_some_and(|p| {
                        // 连接状态可独立变化。同一观测时刻的账户数值则必须一致。
                        let prior = Account {
                            ws_healthy: a.ws_healthy,
                            recovery_ready: a.recovery_ready,
                            ..p.accounts[v]
                        };
                        a.ts_us < prior.ts_us
                            || a.reconciled_us < prior.reconciled_us
                            || (a.ts_us == prior.ts_us
                                && (*a != prior || self.spent[v] != Load::default()))
                    })
                    || (a.maintenance == 0.
                        && (a.other_gross > 0. || self.assets.iter().any(|x| x.inv.pos[v] != 0)))
            })
        {
            self.invalidate();
            return false;
        }
        // 核验正常的场所仍可按其最新权限减仓。异常所不释放成交预扣，不推进风险恢复。
        self.gap = false;
        for (v, a) in f.accounts.iter().enumerate() {
            let verified = match self.streams[v] {
                Stream::Healthy => true,
                Stream::Down => false,
                Stream::VerifyFrom(start) => a.reconciled_us >= start,
            };
            if !f.ready(a, self.now, self.limits) || !verified {
                if !a.ws_healthy && self.streams[v] != Stream::Down {
                    // 即使没有独立断流事件，离线帧中的核验也不能用于重连后复开。
                    self.streams[v] = Stream::VerifyFrom(self.now.saturating_add(1));
                } else if !a.recovery_ready && self.streams[v] == Stream::Healthy {
                    self.streams[v] = self.require_check(v);
                }
                self.gap = true;
                continue;
            }
            self.streams[v] = Stream::Healthy;
            self.total[v].replace(self.spent[v], Load::default());
            self.spent[v] = Load::default();
            let fresh = old.is_none_or(|p| a.ts_us > p.accounts[v].ts_us);
            self.locks[v].sample(*a, self.total[v], f.transfer_pending, fresh, old.is_none());
        }
        self.frame = Some(f);
        !self.gap
    }
    /// L1 数量为共同标的单位。使用日内价格上界，旧挂单不能因盘口下移释放资金。
    pub fn update_book(&mut self, asset: usize, book: [Option<Top>; 3]) -> bool {
        let Some(a) = self.assets.get_mut(asset) else {
            return false;
        };
        let mut price = a.price;
        for (v, t) in book.iter().enumerate() {
            if let Some(t) = t {
                if !t.valid()
                    || t.source_us > self.now
                    || t.source_us < a.watermarks[v]
                    || t.ask * a.spec.base_atoms_per_lot as f64 / ATOMS as f64 > 1e12
                {
                    a.book = [None; 3];
                    return false;
                }
                price = price.max(t.ask);
            }
        }
        for (v, t) in book.iter().enumerate() {
            if let Some(t) = t {
                a.watermarks[v] = t.source_us;
            }
        }
        a.book = book;
        if price != a.price {
            a.price = price;
            a.sync(&mut self.total);
        }
        true
    }
    /// 有效可执行价只依赖 L1。中心模型失效时仍能保护已经确认的敞口。
    pub fn execution_top(&self, asset: usize, venue: usize) -> Option<Top> {
        self.assets
            .get(asset)?
            .book
            .get(venue)?
            .filter(|q| q.fresh(self.now, self.limits.book_ttl_us))
    }
    pub fn reserve(&mut self, r: Request) -> (Decision, Option<Ticket>) {
        let d = self.preview(r);
        // 不得用旧量的信号预留另一数量，行情或预算改变必须重新决策。
        if r.purpose == Purpose::PreHedge && d.lots != r.lots {
            return (d.reject(d.limit, d.limited_at), None);
        }
        if d.lots == 0 {
            return (d, None);
        }
        let a = &mut self.assets[r.asset];
        a.inv.add(r, i64::from(d.lots));
        a.sync(&mut self.total);
        (
            d,
            Some(Ticket {
                book_id: self.id,
                request: Request { lots: d.lots, ..r },
                filled: 0,
                terminal: false,
                reduce_only: d.reduce_only,
                anchor_reduce_only: d.anchor_reduce_only,
            }),
        )
    }
    /// 只接受累计回报。撤单在途仍按全额占用，部分成交转为持仓及待核对保证金。
    pub fn report(&mut self, t: &mut Ticket, filled: u32, terminal: bool) -> bool {
        let r = t.request;
        if self.id != t.book_id
            || filled < t.filled
            || filled > r.lots
            || (t.terminal && filled != t.filled)
        {
            self.invalidate();
            return false;
        }
        if t.terminal {
            return true;
        }
        let Some(a) = self.assets.get_mut(r.asset) else {
            self.invalidate();
            return false;
        };
        let v = r.venue;
        if a.inv.working[v][dir(r.side)] < i64::from(r.lots - t.filled) {
            self.invalidate();
            return false;
        }
        let delta = filled - t.filled;
        let done = terminal || filled == r.lots;
        a.inv
            .add(r, -i64::from(if done { r.lots - t.filled } else { delta }));
        if delta > 0 {
            let c = a.spec.contracts[v];
            let amount = f64::from(delta) * a.per_lot();
            let debt = Load {
                im: if t.reduce_only {
                    0
                } else {
                    money(amount * c.im_rate)
                },
                mm: if t.reduce_only {
                    0
                } else {
                    money(amount * c.mm_rate)
                },
                loss: money(amount * c.loss_rate),
                ..Default::default()
            };
            self.spent[v].replace(Load::default(), debt);
            self.total[v].replace(Load::default(), debt);
            a.inv.pos[v] += i64::from(r.side) * i64::from(delta);
            self.last_fill_us[v] = self.now;
            self.fill_seq += 1;
        }
        t.filled = filled;
        t.terminal = done;
        a.sync(&mut self.total);
        true
    }
}
