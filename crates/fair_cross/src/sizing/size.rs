use super::{
    book::{Asset, Inventory, Load},
    *,
};
type Bound = (Limit, Option<usize>);

#[derive(Clone, Copy)]
enum Trial<'a> {
    New,
    Existing(&'a Ticket),
    AfterCancels,
    ClosingPair,
}

/// 只在手数缩小时记录新约束，等值时沿用先命中的原因，便于逐单复核。
fn clamp(d: &mut Decision, bound: i64, why: Limit, venue: Option<usize>) {
    if bound < i64::from(d.lots) {
        d.lots = bound.max(0) as u32;
        d.limit = why;
        d.limited_at = venue;
    }
}
pub(super) fn lots(base: f64, atoms: i64) -> u32 {
    (base * ATOMS as f64 / atoms as f64).floor() as u32
}
fn project(total: [Load; 3], old: [Load; 3], new: [Load; 3]) -> [Load; 3] {
    let mut out = total;
    for v in 0..3 {
        out[v].replace(old[v], new[v]);
    }
    out
}

struct Check<'a> {
    asset: &'a Asset,
    portfolio: &'a Portfolio,
    frame: &'a Frame,
    inv: Inventory,
    request: Request,
    opening: [bool; 3],
    capital: f64,
}

impl Check<'_> {
    /// 固定方向、整单禁止穿零，各项上界随候选量单调收紧，不需要逐手遍历。
    fn test(&self, n: u32) -> Result<f64, Bound> {
        let mut inv = self.inv;
        inv.add(self.request, i64::from(n));
        let l = self.portfolio.limits;
        let current = self.asset.exposure(inv);
        let next = project(self.portfolio.total, self.asset.used, current);
        let keep = if matches!(
            self.request.purpose,
            Purpose::Entry | Purpose::Sweep | Purpose::PreHedge
        ) {
            1. - l.entry_buffer
        } else {
            1.
        };
        let mut capital = 0.;
        let mut gross = 0.;
        let increasing = self.opening.iter().any(|b| *b);
        for v in 0..3 {
            let a = self.frame.accounts[v];
            let b = a.balance(next[v], Default::default());
            gross += b.gross;
            capital += b.capital;
            if !self.opening[v] {
                continue;
            }
            if inv.worst(v) > i64::from(self.asset.spec.contracts[v].max_inventory_lots) {
                return Err((Limit::Inventory, Some(v)));
            }
            if b.gross >= keep * a.max_gross {
                return Err((Limit::VenueGross, Some(v)));
            }
            if b.gross >= keep * b.leverage_cap * b.capital {
                return Err((Limit::Leverage, Some(v)));
            }
            if b.free <= (1. - keep) * a.available.max(0.) {
                return Err((Limit::InitialMargin, Some(v)));
            }
            if b.cover * keep <= b.open_above * b.maintenance {
                return Err((Limit::Maintenance, Some(v)));
            }
        }
        // 已经确认的净仓可以利用预留的 Binance 额度。平仓不会提前释放任何毛仓。
        if increasing {
            let eff = self.capital.min(capital);
            if gross >= keep * l.leverage * eff {
                return Err((Limit::PortfolioGross, None));
            }
            if current.iter().map(|x| x.gross()).sum::<f64>()
                > self.asset.spec.max_gross_fraction * eff
            {
                return Err((Limit::SymbolGross, None));
            }
            if next.iter().map(|x| x.basis()).sum::<f64>() > l.basis_loss_fraction * eff {
                return Err((Limit::Basis, None));
            }
            if next.iter().map(|x| x.exit()).sum::<f64>() > l.exit_loss_fraction * eff {
                return Err((Limit::ExitCost, None));
            }
        }
        if matches!(
            self.request.purpose,
            Purpose::Entry | Purpose::Sweep | Purpose::PreHedge
        ) && next[BINANCE].net() > l.max_net_fraction * self.capital
        {
            return Err((Limit::NetExposure, None));
        }
        Ok(gross)
    }
}

impl Portfolio {
    /// 持仓保护与开仓共享快照，但不共用开仓许可。
    pub fn accounts_ready(&self) -> bool {
        !self.gap
            && self
                .frame
                .as_ref()
                .is_some_and(|f| f.fresh(self.now, self.limits))
    }

    fn planned(&self, s: &Instrument, capital: f64) -> f64 {
        let qty = s.base_quantity * (capital * self.limits.leverage / s.reference_gross);
        (qty * ATOMS as f64 / s.base_atoms_per_lot as f64).min(f64::from(s.unit_cap_lots))
    }
    pub fn unit_lots(&self, asset: usize) -> u32 {
        let Some(s) = self.spec(asset) else { return 0 };
        self.frame
            .as_ref()
            .filter(|f| {
                !self.gap
                    && f.fresh(self.now, self.limits)
                    && self.now >= s.valid_from_us
                    && self.now <= s.valid_until_us
            })
            .map_or(0, |f| {
                self.planned(s, self.reference_capital(f)).floor() as u32
            })
    }
    /// 同向卫星所合计，计入其他在途单。复核原单时只扣回自己的剩余量。
    /// 容量以本金、计划、合约上限和本次测试预算中最小的一项计。
    pub fn pair_budget(
        &self,
        asset: usize,
        venue: usize,
        side: i8,
        own: u32,
        trial_cap: Option<f64>,
    ) -> ([i64; 3], u32, u64) {
        let Some(a) = self.assets.get(asset).filter(|_| venue <= BINANCE) else {
            return ([0; 3], 0, 0);
        };
        let Some(f) = self.frame.as_ref() else {
            return (a.inv.pos, 0, 0);
        };
        let c = self.reference_capital(f);
        let cap = (self.limits.entry_fraction * c).min(trial_cap.unwrap_or(f64::INFINITY));
        let n = ((cap / a.per_lot()).floor() as u32)
            .min(self.planned(&a.spec, c).floor() as u32)
            .min(a.spec.contracts[venue].max_inventory_lots)
            .min(a.spec.contracts[BINANCE].max_inventory_lots);
        let mut used = 0;
        for i in 0..BINANCE {
            used += a.inv.pos[i].unsigned_abs();
            if a.inv.pos[i] * i64::from(side) >= 0 {
                used += (a.inv.working[i][dir(side)] as u64).saturating_sub(if i == venue {
                    u64::from(own)
                } else {
                    0
                });
            }
        }
        (a.inv.pos, n, used.max(a.inv.pos[BINANCE].unsigned_abs()))
    }
    /// 盘中只使用本次组合计划的深度比例。过期的行情不能进入打分。
    pub fn rx_prehedge(
        &self,
        asset: usize,
        parent: u32,
        side: i8,
    ) -> Option<Result<PreHedgeSize, PreHedgeBlock>> {
        let top = self.execution_top(asset, BINANCE)?;
        Some(
            self.spec(asset)?
                .rx_prehedge(parent, side, top, self.limits.depth_fraction),
        )
    }

    /// 预览不改变额度。发单必须调用 reserve 在同一单写者内复核并提交。
    pub fn preview(&self, r: Request) -> Decision {
        self.quote(r, Trial::New)
    }
    /// 只回答若本标的全部未成量撤成，当前是否至少还能合法吃一手。
    /// 不发 Ticket，不释放在途量。实际提交仍用真实终态后的 reserve。
    pub fn can_protect_after_cancels(&self, r: Request) -> bool {
        r.purpose == Purpose::Protect && self.quote(r, Trial::AfterCancels).lots > 0
    }
    /// 复核时只在本次试算内扣回自己的未成交量。实际额度一直保留到终态。
    pub fn review(&self, t: &Ticket, price: f64) -> Decision {
        if t.terminal || t.book_id != self.id {
            return Decision::empty(0);
        }
        let req = Request {
            price,
            lots: t.request.lots - t.filled,
            ..t.request
        };
        self.quote(req, Trial::Existing(t))
    }
    /// 两腿已部分配平且差额不足单独报单时，按各自真实持仓分两次减仓。
    /// 先减较大腿，只允许整腿已可报且另一腿也可执行的情况。回报后重新走净仓保护。
    fn drain_pair(&self, r: Request, inv: Inventory) -> Decision {
        let invalid = || Decision::empty(r.lots).reject(Limit::NoFlip, Some(r.venue));
        let v = r.venue;
        let Some(k) = (0..3).find(|&k| k != v && inv.pos[k] != 0) else {
            return invalid();
        };
        if (0..3).any(|i| i != v && i != k && inv.pos[i] != 0)
            || (v != BINANCE && k != BINANCE)
            || inv.pos[v].signum() != -inv.pos[k].signum()
            || inv.pos[v].abs() < inv.pos[k].abs()
            || inv.pos[v] * i64::from(r.side) >= 0
            || inv.outstanding(1) != 0
            || inv.outstanding(-1) != 0
            || !self.accounts_ready()
        {
            return invalid();
        }
        let Some(spec) = self.spec(r.asset) else {
            return invalid();
        };
        let Some(top) = self.execution_top(r.asset, k) else {
            return invalid();
        };
        let (px, depth) = if inv.pos[k] > 0 {
            (top.bid, top.bid_size)
        } else {
            (top.ask, top.ask_size)
        };
        let other = inv.pos[k].unsigned_abs();
        if !self.frame.is_some_and(|f| f.accounts[k].reduce)
            || self.balances().is_none_or(|b| b[k].halt)
            || spec
                .minimum_order(k, px)
                .is_none_or(|n| other < u64::from(n))
            || other > u64::from(spec.contracts[k].max_order_lots)
            || other
                > u64::from(lots(
                    depth * self.limits.depth_fraction,
                    spec.base_atoms_per_lot,
                ))
        {
            return invalid();
        }
        let mut d = self.quote(
            Request {
                purpose: Purpose::Protect,
                ..r
            },
            Trial::ClosingPair,
        );
        if !d.reduce_only || i64::from(d.lots) != inv.pos[v].abs() {
            return invalid();
        }
        d.anchor_reduce_only = true;
        d
    }
    fn quote(&self, r: Request, trial: Trial<'_>) -> Decision {
        let mut d = Decision::empty(r.lots);
        let Some(a) = self.assets.get(r.asset) else {
            return d;
        };
        let v = r.venue;
        let s = r.side;
        let pair_exit = r.purpose == Purpose::PairExit;
        let entry = matches!(r.purpose, Purpose::Entry | Purpose::Sweep) || pair_exit;
        let early = r.purpose == Purpose::PreHedge;
        if v > BINANCE
            || (entry && v == BINANCE && !(pair_exit && self.residual.is_some()))
            || !matches!(s, 1 | -1)
            || r.lots == 0
            || !positive(r.price)
            || r.price > a.price
        {
            return d;
        }
        if pair_exit
            && self.residual.is_some()
            && matches!(trial, Trial::New)
            && (a.inv.net() != 0 || v == BINANCE)
        {
            return self.drain_pair(r, a.inv);
        }
        // 另一所断流时，只有可信本所的 IOC 可以减少已确认仓位；禁止跨所新开。
        // 下方仍检查净仓、反向在途、ReduceOnly 权限、接管与一档数量。
        let reducing = r.purpose == Purpose::Protect && a.inv.pos[v] * i64::from(s) < 0;
        let Some(f) = self
            .frame
            .as_ref()
            .filter(|_| self.accounts_ready() || (reducing && self.account_trusted(v)))
        else {
            return d.reject(Limit::StaleAccount, None);
        };
        d.frame_us = f.ts_us;
        let spec = &a.spec;
        if self.now < spec.valid_from_us || self.now > spec.valid_until_us {
            return d.reject(Limit::ExpiredPlan, None);
        }
        let mut inv = a.inv;
        match trial {
            Trial::New | Trial::ClosingPair => {}
            Trial::AfterCancels => inv.working = [[0; 2]; 3],
            Trial::Existing(_) => {
                if inv.working[v][dir(s)] < i64::from(r.lots) {
                    return d;
                }
                inv.add(r, -i64::from(r.lots));
            }
        }
        let l = self.limits;
        let total = if !matches!(trial, Trial::New) {
            project(self.total, a.used, a.exposure(inv))
        } else {
            self.total
        };
        let balances: [Balance; 3] =
            std::array::from_fn(|k| f.accounts[k].balance(total[k], self.locks[k]));
        d.capital = l
            .capital
            .min(balances.iter().map(|b| b.capital).sum::<f64>())
            .max(0.);
        d.gross_before = balances.iter().map(|b| b.gross).sum();
        d.gross_after = d.gross_before;
        d.gross_limit = d.capital * l.leverage;
        let reference = self.reference_capital(f);
        let target = self.planned(spec, reference);
        d.unit_lots = target.floor() as u32;
        d.slice_lots = (target * l.slice_fraction).floor() as u32;
        d.notional_per_lot = a.per_lot();
        d.position_lots = inv.pos[v];
        d.portfolio_net_lots = inv.net();
        d.entry_cap_lots = (reference * l.entry_fraction / d.notional_per_lot).floor() as u32;
        d.lots = r.lots;
        d.limit = Limit::Requested;
        if pair_exit
            && (inv.outstanding(1) != 0
                || inv.outstanding(-1) != 0
                || inv.pos[v] * i64::from(s) >= 0
                || inv.pos[v] != -inv.pos[BINANCE])
        {
            return d.reject(Limit::NoFlip, Some(v));
        }
        let resting =
            self.residual.is_some() && matches!(trial, Trial::Existing(t) if t.filled > 0);
        if early {
            let parents = [inv.working[0][dir(-s)], inv.working[1][dir(-s)]];
            if v != BINANCE
                || inv.pos != [0; 3]
                || inv.working[BINANCE] != [0; 2]
                || inv.outstanding(s) != 0
                || parents.iter().filter(|&&n| n > 0).count() != 1
            {
                return d.reject(Limit::HedgeFirst, None);
            }
            clamp(
                &mut d,
                parents[0].max(parents[1]) / 4,
                Limit::EntryBudget,
                Some(v),
            );
        }
        let carried = if entry && inv.net() != 0 {
            if pair_exit
                || inv.outstanding(1) != 0
                || inv.outstanding(-1) != 0
                || self.accumulating(r.asset) != Some((v, s))
            {
                return d.reject(Limit::HedgeFirst, None);
            }
            inv.net().abs()
        } else {
            0
        };
        if entry {
            let already = inv.working[BITGET][dir(s)] + inv.working[GATE][dir(s)] + carried;
            d.committed_lots = already;
            if let Some((_, cap)) = self.residual.filter(|_| !resting && !pair_exit) {
                // 老成交按日内价格上界计值。换单也只能动用原组尚未使用的金额。
                let available = cap - carried as f64 * a.per_lot();
                let left = lots(available / r.price, spec.base_atoms_per_lot);
                clamp(&mut d, i64::from(left), Limit::EntryBudget, Some(v));
            }
            let remaining = i64::from(d.unit_lots) - already;
            let budget = i64::from(d.entry_cap_lots) - already;
            clamp(&mut d, remaining, Limit::RiskUnit, None);
            let slice = i64::from(d.slice_lots) - already;
            clamp(&mut d, slice, Limit::Slice, None);
            clamp(&mut d, budget, Limit::EntryBudget, None);
        } else if !early {
            d.committed_lots = inv.outstanding(s);
            let signed = if matches!(trial, Trial::ClosingPair) {
                inv.pos[v]
            } else {
                inv.net()
            };
            let remaining = -i64::from(s) * signed - d.committed_lots;
            clamp(&mut d, remaining, Limit::ConfirmedNet, None);
        }
        if d.lots == 0 {
            return d;
        }
        let mut ctx = Check {
            asset: a,
            portfolio: self,
            frame: f,
            inv,
            request: r,
            opening: [false; 3],
            capital: d.capital,
        };
        let mut min_lots = 1;
        let mut min_at = v;
        let mut waive_rx_notional = false;
        for (k, side) in [(v, s), (BINANCE, -s)]
            .into_iter()
            .take(if entry { 2 } else { 1 })
        {
            let c = spec.contracts[k];
            let b = balances[k];
            let local = f.accounts[k];
            if !c.enabled || b.halt {
                return d.reject(Limit::Halt, Some(k));
            }
            let Some(t) = a.book[k].filter(|t| t.fresh(self.now, l.book_ttl_us)) else {
                return d.reject(Limit::StaleBook, Some(k));
            };
            // 真实对冲接替虚拟预留。只有首腿试算时才需扣除全体尚待承接量。
            let held = if k == v {
                inv.working[k][dir(side)]
            } else {
                inv.pending(k, side)
            };
            let closing = inv.pos[k] * i64::from(side) < 0;
            if k == v {
                d.reduce_only = closing;
            } else {
                d.anchor_reduce_only = closing;
            }
            if closing {
                if !local.reduce {
                    return d.reject(Limit::Direction, Some(k));
                }
                clamp(&mut d, inv.pos[k].abs() - held, Limit::NoFlip, Some(k));
            } else {
                if let Some(j) = balances.iter().position(|b| b.joint_lock) {
                    return d.reject(Limit::JointLock, Some(j));
                }
                if f.transfer_pending {
                    return d.reject(Limit::JointLock, None);
                }
                if b.local_lock {
                    return d.reject(Limit::LocalLock, Some(k));
                }
                if !(if side == 1 {
                    c.buy_open && local.buy_open
                } else {
                    c.sell_open && local.sell_open
                }) {
                    return d.reject(Limit::Direction, Some(k));
                }
                ctx.opening[k] = true;
            }
            clamp(
                &mut d,
                i64::from(c.max_order_lots),
                Limit::OrderCap,
                Some(k),
            );
            // 首腿买入需要在 Binance 卖出，使用可成交的 bid_size。卖入方向对称。
            if early {
                // 回补方向取另一侧的可吃量。提前买入若先成，必须能在 bid 卖回。
                let maker = if side == 1 { t.bid } else { t.ask };
                if maker != r.price || !local.reduce {
                    return d.reject(Limit::Direction, Some(v));
                }
                if !spec.rx_can_return_step(side, t.bid) {
                    return d.reject(Limit::MinOrder, Some(v));
                }
                let depth_lots = spec.rx_depth_lots(t, side, l.depth_fraction);
                d.depth_left = depth_lots;
                clamp(&mut d, i64::from(depth_lots), Limit::Depth, Some(v));
            }
            if r.purpose == Purpose::Sweep
                && (inv.pos != [0; 3]
                    || inv.outstanding(1) != 0
                    || inv.outstanding(-1) != 0
                    || (k == v && r.price != if side == 1 { t.ask } else { t.bid }))
            {
                return d.reject(Limit::HedgeFirst, None);
            }
            let px =
                if k != v || matches!(r.purpose, Purpose::Protect | Purpose::Sweep) || pair_exit {
                    let (depth, px) = if side == 1 {
                        (t.ask_size, t.ask)
                    } else {
                        (t.bid_size, t.bid)
                    };
                    let available =
                        i64::from(lots(depth * l.depth_fraction, spec.base_atoms_per_lot)) - held;
                    d.depth_left = available.max(0) as u32;
                    clamp(&mut d, available, Limit::Depth, Some(k));
                    px
                } else {
                    r.price
                };
            let min =
                (c.min_notional / (px * spec.base_atoms_per_lot as f64 / ATOMS as f64)).ceil();
            // 只对真实独立 RX 持仓整仓平仓豁免名义。撤单试算、部分减仓、配对
            // 库存净差均无此权限。数量、步长、深度和组合审批依旧生效。
            let small_ioc = f64::from(r.lots) < min
                && k == BINANCE
                && v == BINANCE
                && r.purpose == Purpose::Protect
                && matches!(trial, Trial::New)
                && d.reduce_only
                && r.price == px
                && spec.rx_small_ioc.allows(-s)
                && a.inv.pos == [0, 0, -i64::from(s) * i64::from(r.lots)]
                && a.inv.working == [[0; 2]; 3];
            if !small_ioc && min > f64::from(c.max_order_lots) {
                return d.reject(Limit::MinOrder, Some(k));
            }
            let mut minimum = if small_ioc {
                waive_rx_notional = true;
                c.min_lots
            } else {
                c.min_lots.max(min as u32)
            };
            if k != v {
                minimum = minimum.saturating_sub(carried as u32);
            }
            if minimum > min_lots {
                min_lots = minimum;
                min_at = k;
            }
            if d.lots == 0 {
                return d;
            }
        }
        if matches!(trial, Trial::Existing(t) if
            t.reduce_only != d.reduce_only || t.anchor_reduce_only != d.anchor_reduce_only
        ) {
            return d.reject(Limit::NoFlip, None);
        }
        match ctx.test(d.lots) {
            Ok(gross) => d.gross_after = gross,
            Err(mut why) => {
                let (mut lo, mut hi) = (0, d.lots);
                while hi - lo > 1 {
                    let mid = lo + (hi - lo) / 2;
                    match ctx.test(mid) {
                        Ok(gross) => {
                            lo = mid;
                            d.gross_after = gross;
                        }
                        Err(bound) => {
                            hi = mid;
                            why = bound;
                        }
                    }
                }
                d.lots = lo;
                d.limit = why.0;
                d.limited_at = why.1;
            }
        }
        // 原单部分成交后只允许原价保留。交易所已接受的余量不是一次新报单。
        // 新单仍须满足本所最小委托，累计数量向下对齐两所公倍数，绝不向上凑量。
        let step = spec.order_step(v, entry);
        if step == 0 {
            return d.reject(Limit::MinOrder, Some(v));
        }
        let extra = ((i64::from(d.lots) + carried) % i64::from(step)) as u32;
        if !resting && extra != 0 {
            d.lots = d.lots.saturating_sub(extra);
            if d.lots == 0 {
                return d.reject(Limit::MinOrder, Some(v));
            }
            if let Ok(gross) = ctx.test(d.lots) {
                d.gross_after = gross;
            } else {
                return d.reject(Limit::Invalid, Some(v));
            }
        }
        if waive_rx_notional && d.lots != r.lots {
            return d.reject(Limit::MinOrder, Some(v));
        }
        if !resting && d.lots > 0 && d.lots < min_lots {
            return d.reject(Limit::MinOrder, Some(min_at));
        }
        if matches!(r.purpose, Purpose::Entry | Purpose::Sweep) && d.lots > 0 {
            if let Some((cap, _)) = self.residual {
                if a.book[v]
                    .zip(a.book[BINANCE])
                    .and_then(|(q, b)| spec.residual_bound(v, q, b))
                    .is_none_or(|n| n > cap)
                {
                    return d.reject(Limit::ResidualBudget, Some(v));
                }
            }
        }
        d.rx_small_ioc = waive_rx_notional;
        d.base_atoms = i64::from(d.lots) * spec.base_atoms_per_lot;
        d.native_atoms = i64::from(d.lots) * spec.contracts[v].native_atoms_per_lot;
        d
    }
}
