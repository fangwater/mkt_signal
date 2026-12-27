//! 盘前按原生合约代码核对的只读费率快照，策略热路径只使用定长合约参数。
use super::*;
use anyhow::{ensure, Context, Result};
use std::collections::BTreeMap;

/// 交易意图仍归属 Binance canonical symbol。只有 Gate 订单持有原生紧凑代码，
/// 通用 Gate 编码器统一插入分隔符。这里不能改全局符号规则，否则会影响其他策略。
pub fn gate_order_symbol(symbol: &str) -> &str {
    match symbol {
        "COPPERUSDT" => "XCUUSDT",
        "NATGASUSDT" => "NGUSDT",
        _ => symbol,
    }
}

/// 账户监控既有原生的 XCU_USDT 委托，也有去掉分隔符的 XCUUSDT 仓位。
pub fn gate_canonical(native: &str) -> String {
    match native {
        "XCU_USDT" | "XCUUSDT" => "COPPERUSDT".into(),
        "NG_USDT" | "NGUSDT" => "NATGASUSDT".into(),
        _ => match native.strip_suffix("_USDT") {
            Some(base) => format!("{base}USDT"),
            None => native.to_owned(),
        },
    }
}

/// 私报只允许计划绑定的 Gate 合约或其规范化代码，不能无条件删除任意下划线。
pub fn gate_symbol_matches(symbol: &str, native: &str) -> bool {
    let compact = gate_order_symbol(symbol);
    compact == native
        || native
            .strip_suffix("_USDT")
            .is_some_and(|base| !base.is_empty() && compact.strip_suffix("USDT") == Some(base))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeSnapshot {
    pub as_of_utc: String,
    by_symbol: BTreeMap<String, BTreeMap<String, Fee>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fee {
    symbol: String,
    maker_fee_bp: f64,
    taker_fee_bp: f64,
}
impl FeeSnapshot {
    /// 缺失、错误映射或非法费率均拒绝整批。不会半途切换至研究费率。
    pub fn apply(&self, plan: &mut Plan) -> Result<()> {
        chrono::DateTime::parse_from_rfc3339(&self.as_of_utc).context("invalid fee time")?;
        let mut next = Vec::with_capacity(plan.assets.len());
        for a in &plan.assets {
            let mut contracts = a.contracts;
            let symbol = &a.symbol;
            let base = symbol
                .strip_suffix("USDT")
                .context("expected USDT contract")?;
            let rows = self
                .by_symbol
                .get(symbol)
                .with_context(|| format!("missing fees for {symbol}"))?;
            for (v, key) in ["bitget", "gate", "binance_rx"].into_iter().enumerate() {
                let c = &mut contracts[v];
                if !c.enabled {
                    continue;
                }
                let fee = rows
                    .get(key)
                    .with_context(|| format!("missing {key} fee for {symbol}"))?;
                let native = match v {
                    BITGET => symbol.clone(),
                    GATE => format!(
                        "{}_USDT",
                        gate_order_symbol(symbol)
                            .strip_suffix("USDT")
                            .context("invalid Gate symbol")?
                    ),
                    _ => format!("BINANCE_PERP_{base}_USDT"),
                };
                ensure!(
                    fee.symbol == native
                        && fee.maker_fee_bp.abs() < 1e4
                        && (0.0..1e4).contains(&fee.taker_fee_bp),
                    "invalid {key} fee or symbol for {symbol}"
                );
                c.maker_fee_bp = fee.maker_fee_bp;
                c.taker_fee_bp = fee.taker_fee_bp;
            }
            next.push(contracts);
        }
        for (a, cs) in plan.assets.iter_mut().zip(next) {
            a.contracts = cs;
        }
        Ok(())
    }
}
