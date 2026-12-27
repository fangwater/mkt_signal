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
}

/// 只在手数缩小时记录新约束，等值时沿用先命中的原因，便于逐单复核。
fn clamp(d: &mut Decision, bound: i64, why: Limit, venue: Option<usize>) {
    if bound < i64::from(d.lots) {
        d.lots = bound.max(0) as u32;
        d.limit = why;
        d.limited_at = venue;
    }
}
fn lots(base: f64, atoms: i64) -> u32 {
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
        let keep = if self.request.purpose == Purpose::Entry {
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
        if self.request.purpose == Purpose::Entry
            && next[BINANCE].net() > l.max_net_fraction * self.capital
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
    fn quote(&self, r: Request, trial: Trial<'_>) -> Decision {
        let mut d = Decision::empty(r.lots);
        let Some(a) = self.assets.get(r.asset) else {
            return d;
        };
        let v = r.venue;
        let s = r.side;
        let pair_exit = r.purpose == Purpose::PairExit;
        let entry = r.purpose == Purpose::Entry || pair_exit;
        if v > BINANCE
            || (entry && v == BINANCE)
            || !matches!(s, 1 | -1)
            || r.lots == 0
            || !positive(r.price)
            || r.price > a.price
        {
            return d;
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
            Trial::New => {}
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
        if entry {
            if inv.net() != 0 {
                return d.reject(Limit::HedgeFirst, None);
            }
            let already = inv.working[BITGET][dir(s)] + inv.working[GATE][dir(s)];
            d.committed_lots = already;
            let remaining = i64::from(d.unit_lots) - already;
            let budget = i64::from(d.entry_cap_lots) - already;
            clamp(&mut d, remaining, Limit::RiskUnit, None);
            let slice = i64::from(d.slice_lots) - already;
            clamp(&mut d, slice, Limit::Slice, None);
            clamp(&mut d, budget, Limit::EntryBudget, None);
        } else {
            d.committed_lots = inv.outstanding(s);
            let remaining = -i64::from(s) * inv.net() - d.committed_lots;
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
            let px = if k != v || r.purpose == Purpose::Protect || pair_exit {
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
            if min > f64::from(c.max_order_lots) {
                return d.reject(Limit::MinOrder, Some(k));
            }
            let minimum = c.min_lots.max(min as u32);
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
        // 风险和一档深度的上限可能不是该所可报的整数步长，绝不能向上凑量。
        let step = spec.order_step(v, entry);
        if step == 0 {
            return d.reject(Limit::MinOrder, Some(v));
        }
        if d.lots % step != 0 {
            d.lots -= d.lots % step;
            if d.lots == 0 {
                return d.reject(Limit::MinOrder, Some(v));
            }
            if let Ok(gross) = ctx.test(d.lots) {
                d.gross_after = gross;
            } else {
                return d.reject(Limit::Invalid, Some(v));
            }
        }
        if d.lots > 0 && d.lots < min_lots {
            return d.reject(Limit::MinOrder, Some(min_at));
        }
        d.base_atoms = i64::from(d.lots) * spec.base_atoms_per_lot;
        d.native_atoms = i64::from(d.lots) * spec.contracts[v].native_atoms_per_lot;
        d
    }
}
