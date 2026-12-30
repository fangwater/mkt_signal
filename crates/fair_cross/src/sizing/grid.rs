//! 仅在策略装载时换算。订单按各所可报步长取整，成交按更细的统一单位入账。
use super::{Contract, Instrument, BINANCE};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

/// 方向指已持仓方向。Long 只允许卖出平多，绝不豁免预挂开仓。
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RxSmallIoc {
    #[default]
    Disabled,
    Long,
    Short,
    Both,
}

impl RxSmallIoc {
    pub fn allows(self, position_side: i8) -> bool {
        matches!(
            (self, position_side),
            (Self::Long | Self::Both, 1) | (Self::Short | Self::Both, -1)
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreHedgeBlock {
    BelowStep,
    Depth,
    OrderCap,
    BelowMinimum,
    OrphanGrid,
}

/// 只读的盘口核量结果。组合额度、锁、限频和真实预留在此之后独立审批。
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct PreHedgeSize {
    quarter_lots: u32,
    depth_lots: u32,
    lots: u32,
    side: i8,
    price: f64,
    pub(crate) depth_fraction: f64,
    pub(crate) depth_ratio: f64,
}

impl PreHedgeSize {
    pub fn lots(self) -> u32 {
        self.lots
    }
    pub fn clipped(self) -> bool {
        self.lots < self.quarter_lots
    }
    /// 核量结果和深度上限均已按 RX 原生步长向下取整。
    pub fn has_depth_headroom(self) -> bool {
        self.depth_lots > self.lots
    }
    pub fn matches(self, r: super::Request) -> bool {
        r.purpose == super::Purpose::PreHedge
            && r.venue == BINANCE
            && r.side == self.side
            && r.lots == self.lots
            && r.price == self.price
    }
}

fn gcd(mut a: i64, mut b: i64) -> i64 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

fn lcm(a: i64, b: i64) -> Option<i64> {
    (a / gcd(a, b)).checked_mul(b)
}

impl Contract {
    /// 单笔报单必须是该所步长的整数倍。原有整份回放可以用更粗的单位。
    pub fn step_lots(&self) -> u32 {
        (self.native_step_atoms / self.native_atoms_per_lot).max(1) as u32
    }
}

impl Instrument {
    /// 把盘前一份细分成能准确表示各所最小成交的记账单位。所有资产上限和最小量保持原经济含义。
    pub fn prepare_execution_grid(&mut self) -> Result<u32> {
        let mut scale = 1;
        for c in self.contracts.iter().filter(|c| c.enabled) {
            let (n, step) = (c.native_atoms_per_lot, c.native_step_atoms);
            ensure!(step > 0 && n > 0, "invalid native step for {}", self.symbol);
            scale = lcm(scale, n / gcd(n, step)).context("quantity grid overflow")?;
        }
        ensure!(
            self.base_atoms_per_lot % scale == 0,
            "base step below precision for {}",
            self.symbol
        );
        let k = u32::try_from(scale)?;
        let units = |x: u32| x.checked_mul(k).context("lot limit overflow");
        self.base_atoms_per_lot /= scale;
        self.unit_cap_lots = units(self.unit_cap_lots)?;
        for (v, c) in self
            .contracts
            .iter_mut()
            .enumerate()
            .filter(|(_, c)| c.enabled)
        {
            ensure!(
                c.native_atoms_per_lot % scale == 0,
                "native step below precision for {}",
                self.symbol
            );
            c.native_atoms_per_lot /= scale;
            c.max_inventory_lots = units(c.max_inventory_lots)?;
            c.max_order_lots = units(c.max_order_lots)?;
            c.min_lots = units(c.min_lots)?;
            self.initial_positions[v] = self.initial_positions[v]
                .checked_mul(scale)
                .context("position overflow")?;
        }
        Ok(k)
    }

    /// 历史回放对照。旧筛选要求任意一格都能直接退出。
    pub fn can_exit_each_fill(&self, v: usize, local_bid: f64, anchor_bid: f64) -> bool {
        if v >= BINANCE {
            return false;
        }
        let c = self.contracts[v];
        let b = self.contracts[BINANCE];
        let n = c.step_lots();
        c.enabled
            && b.enabled
            && n == b.step_lots()
            && [(c, local_bid), (b, anchor_bid)].iter().all(|(k, px)| {
                n >= k.min_lots
                    && px.is_finite()
                    && *px > 0.
                    && f64::from(n) * self.base_atoms_per_lot as f64 * px
                        >= k.min_notional * super::ATOMS as f64
            })
    }
    /// 常规委托的数量、名义、原生步长下限。整仓 IOC 例外不改变此口径。
    pub fn minimum_order(&self, venue: usize, px: f64) -> Option<u32> {
        let c = self.contracts.get(venue)?;
        if !c.enabled || !super::positive(px) {
            return None;
        }
        let amount =
            (c.min_notional / (px * self.base_atoms_per_lot as f64 / super::ATOMS as f64)).ceil();
        if amount > f64::from(c.max_order_lots) {
            return None;
        }
        let step = c.step_lots();
        let n = c
            .min_lots
            .max(amount as u32)
            .div_ceil(step)
            .checked_mul(step)?;
        (n <= c.max_order_lots).then_some(n)
    }

    /// 预挂若只成交一格且父单撤成，必须能独立退出。普通门槛仍按保守 bid 估算。
    pub(super) fn rx_can_return_step(&self, side: i8, bid: f64) -> bool {
        let c = &self.contracts[BINANCE];
        let step = c.step_lots();
        c.enabled
            && super::positive(bid)
            && c.min_lots <= step
            && step <= c.max_order_lots
            && (self.rx_small_ioc.allows(side) || self.minimum_order(BINANCE, bid) == Some(step))
    }

    /// 和实际审批共享同侧退出深度。先限定可吃份额，再向下对齐 RX 步长。
    pub(super) fn rx_depth_lots(&self, top: crate::Top, side: i8, fraction: f64) -> u32 {
        if !matches!(side, -1 | 1) || !top.valid() || !(fraction > 0. && fraction <= 1.) {
            return 0;
        }
        let depth = if side == 1 {
            top.bid_size
        } else {
            top.ask_size
        };
        let step = self.contracts[BINANCE].step_lots();
        super::size::lots(depth * fraction, self.base_atoms_per_lot) / step * step
    }

    /// FIFO 和越价共用。先按父单、退出深度核量，再验缩后整单开仓和一格独立退出。
    pub fn rx_prehedge(
        &self,
        parent: u32,
        side: i8,
        top: crate::Top,
        depth_fraction: f64,
    ) -> Result<PreHedgeSize, PreHedgeBlock> {
        let step = self.contracts[BINANCE].step_lots();
        let quarter_lots = (parent / 4) / step * step;
        if quarter_lots == 0 {
            return Err(PreHedgeBlock::BelowStep);
        }
        let depth_lots = self.rx_depth_lots(top, side, depth_fraction);
        let lots = quarter_lots.min(depth_lots);
        if lots == 0 {
            return Err(PreHedgeBlock::Depth);
        }
        if lots > self.contracts[BINANCE].max_order_lots {
            return Err(PreHedgeBlock::OrderCap);
        }
        let (price, depth) = if side == 1 {
            (top.bid, top.bid_size)
        } else {
            (top.ask, top.ask_size)
        };
        if self
            .minimum_order(BINANCE, price)
            .is_none_or(|min| lots < min)
        {
            return Err(PreHedgeBlock::BelowMinimum);
        }
        if !self.rx_can_return_step(side, top.bid) {
            return Err(PreHedgeBlock::OrphanGrid);
        }
        let atoms = i64::from(lots)
            .checked_mul(self.base_atoms_per_lot)
            .filter(|&n| n > 0)
            .ok_or(PreHedgeBlock::BelowMinimum)?;
        let depth_ratio = depth / (atoms as f64 / super::ATOMS as f64);
        if !depth_ratio.is_finite() {
            return Err(PreHedgeBlock::Depth);
        }
        Ok(PreHedgeSize {
            quarter_lots,
            depth_lots,
            lots,
            side,
            price,
            depth_fraction,
            depth_ratio,
        })
    }

    /// 两所部分成交形成的净量落在 gcd 格上。取 RX 门槛以下的最大可达净量，
    /// 同时覆盖对冲向下取整和卫星所本地平仓的尾数。两端按 bid 求门槛，用较高 ask 计风险。
    pub fn residual_bound(&self, v: usize, local: crate::Top, anchor: crate::Top) -> Option<f64> {
        if v >= BINANCE || !local.valid() || !anchor.valid() {
            return None;
        }
        let step = self.contracts[v].step_lots();
        let grid = gcd(
            i64::from(step),
            i64::from(self.contracts[BINANCE].step_lots()),
        ) as u32;
        let rx = (self.minimum_order(BINANCE, anchor.bid)? - 1) / grid * grid;
        let sat = (self.minimum_order(v, local.bid)? - 1) / step * step;
        Some(
            f64::from(rx.max(sat)) * self.base_atoms_per_lot as f64 / super::ATOMS as f64
                * local.ask.max(anchor.ask),
        )
    }

    /// 首腿确保整单在 Binance 可承接。实际对冲只按选中场所的步长向下取整。
    pub fn order_step(&self, venue: usize, entry: bool) -> u32 {
        let local = self.contracts[venue].step_lots();
        if !entry {
            return local;
        }
        let anchor = self.contracts[BINANCE].step_lots();
        if local == anchor || local == 1 || anchor == 1 {
            local.max(anchor)
        } else {
            lcm(i64::from(local), i64::from(anchor))
                .and_then(|x| u32::try_from(x).ok())
                .unwrap_or(0)
        }
    }
}
