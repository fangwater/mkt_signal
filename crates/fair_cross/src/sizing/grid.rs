//! 仅在策略装载时换算。订单按各所可报步长取整，成交按更细的统一单位入账。
use super::{Contract, Instrument, BINANCE};
use anyhow::{ensure, Context, Result};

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

    /// 限时联调没有外部库存可用来合并尾量。两腿最小成交都应能逐格反向减仓。
    /// 不假设 RX 或 UTA 豁免 ReduceOnly 的最低名义。按当前 bid 校验，不能保证未来价格。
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
