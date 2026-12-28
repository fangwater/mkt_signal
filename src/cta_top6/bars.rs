//! Completed one-minute rows and their 5m / 15m / 1h aggregation.
use super::stats::quantile;
use crate::factor_pub::depth_book::DepthUpdateStats;
use crate::factor_pub::trade_flow_feature_pub::local_baseline::BaselineBar;

pub const EPS: f64 = 1e-9;
/// Book levels 5..=19 feed the outer-book geometry.
pub const OUTER_LEVELS: usize = 15;
pub const MINUTE_SECS: i64 = 60;
pub const DAY_SECS: i64 = 86_400;

/// State fields carry forward when missing; flow fields become zero.
#[derive(Debug, Clone, Copy)]
pub struct BookSide {
    pub touch: f64,
    /// Cumulative notional within 10/20/50/100 bps, then the whole side.
    pub notional: [f64; 5],
    pub levels: f64,
    /// Distance in bps needed to accumulate 50k and 100k USDT.
    pub bps_to: [f64; 2],
    pub outer: [(f64, f64); OUTER_LEVELS],
    pub add: f64,
    pub sub: f64,
    pub add_count: f64,
    pub sub_count: f64,
    pub touch_add: f64,
    pub touch_sub: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct TradeSide {
    pub vwap: f64,
    pub amount: f64,
    pub large: f64,
    pub small: f64,
    pub count: f64,
}

/// `book` is `[bid, ask]`, `trade` is `[buy, sell]`; `ts` is the minute start in seconds.
#[derive(Debug, Clone, Copy)]
pub struct Minute {
    pub ts: i64,
    pub close: f64,
    pub book: [BookSide; 2],
    pub trade: [TradeSide; 2],
}

impl Minute {
    /// Convert a completed one-minute bar from the shared live aggregator.
    /// Absent values stay NaN; call [`Minute::fill_missing`] before use.
    pub fn from_baseline(bar: &BaselineBar) -> Self {
        let positive = |v: f64| if v > 0.0 { v } else { f64::NAN };
        let depth = bar.full_depth.clone().unwrap_or_default();
        let stats = bar.depth_stats;
        let stat = |f: fn(&DepthUpdateStats) -> f64| stats.as_ref().map_or(f64::NAN, f);
        let ladder = |levels: &[(f64, f64)]| -> (f64, [(f64, f64); OUTER_LEVELS]) {
            let level = |i: usize| match levels[i] {
                (price, size) if price > 0.0 => (price, size),
                _ => (f64::NAN, f64::NAN),
            };
            (level(0).0, std::array::from_fn(|i| level(i + 5)))
        };
        let (bid, bid_outer) = ladder(&bar.depth20.bids);
        let (ask, ask_outer) = ladder(&bar.depth20.asks);
        Self {
            ts: bar.start_ms.div_euclid(1000),
            close: positive(bar.close),
            book: [
                BookSide {
                    touch: bid,
                    notional: [
                        depth.depth_bid_notional_bps10,
                        depth.depth_bid_notional_bps20,
                        depth.depth_bid_notional_bps50,
                        depth.depth_bid_notional_bps100,
                        depth.depth_bid_notional_all,
                    ],
                    levels: depth.depth_n_bid,
                    bps_to: [depth.depth_bid_bps_to_50k, depth.depth_bid_bps_to_100k],
                    outer: bid_outer,
                    add: depth.depth_bid_add_notional,
                    sub: depth.depth_bid_sub_notional,
                    add_count: stat(|s| s.added[0] as f64),
                    sub_count: stat(|s| s.removed[0] as f64),
                    touch_add: depth.depth_touch_bid_add_notional,
                    touch_sub: depth.depth_touch_bid_sub_notional,
                },
                BookSide {
                    touch: ask,
                    notional: [
                        depth.depth_ask_notional_bps10,
                        depth.depth_ask_notional_bps20,
                        depth.depth_ask_notional_bps50,
                        depth.depth_ask_notional_bps100,
                        depth.depth_ask_notional_all,
                    ],
                    levels: depth.depth_n_ask,
                    bps_to: [depth.depth_ask_bps_to_50k, depth.depth_ask_bps_to_100k],
                    outer: ask_outer,
                    add: depth.depth_ask_add_notional,
                    sub: depth.depth_ask_sub_notional,
                    add_count: stat(|s| s.added[1] as f64),
                    sub_count: stat(|s| s.removed[1] as f64),
                    touch_add: stat(|s| s.ask_touch_after[0]),
                    touch_sub: stat(|s| s.ask_touch_after[1]),
                },
            ],
            trade: [
                TradeSide {
                    vwap: positive(bar.buy_vwap),
                    amount: bar.buy_amount,
                    large: bar.large_buy,
                    small: bar.small_buy,
                    count: bar.buy_count as f64,
                },
                TradeSide {
                    vwap: positive(bar.sell_vwap),
                    amount: bar.sell_amount,
                    large: bar.large_sell,
                    small: bar.small_sell,
                    count: bar.sell_count as f64,
                },
            ],
        }
    }

    /// Column names of [`Minute::values`], matching the research minute files.
    pub fn columns() -> Vec<String> {
        let mut out = vec!["ts".to_string(), "close".to_string()];
        for side in ["bid", "ask"] {
            out.push(format!("{side}0p"));
            for band in ["bps10", "bps20", "bps50", "bps100", "all"] {
                out.push(format!("depth_{side}_notional_{band}"));
            }
            out.push(format!("depth_n_{side}"));
            for target in ["50k", "100k"] {
                out.push(format!("depth_{side}_bps_to_{target}"));
            }
            for level in 5..5 + OUTER_LEVELS {
                out.push(format!("{side}{level}p"));
                out.push(format!("{side}{level}v"));
            }
            for flow in ["add_notional", "sub_notional", "add_count", "sub_count"] {
                out.push(format!("depth_{side}_{flow}"));
            }
            for flow in ["add_notional", "sub_notional"] {
                out.push(format!("depth_touch_{side}_{flow}"));
            }
        }
        for side in ["buy", "sell"] {
            out.push(format!("{side}_vwap"));
            out.push(format!("{side}_amount"));
            out.push(format!("large_{side}"));
            out.push(format!("small_{side}"));
            out.push(format!("{side}_count"));
        }
        out
    }

    pub fn values(&self) -> Vec<f64> {
        let mut out = vec![self.ts as f64, self.close];
        for b in &self.book {
            out.push(b.touch);
            out.extend(b.notional);
            out.push(b.levels);
            out.extend(b.bps_to);
            out.extend(b.outer.iter().flat_map(|(price, size)| [*price, *size]));
            out.extend([b.add, b.sub, b.add_count, b.sub_count]);
            out.extend([b.touch_add, b.touch_sub]);
        }
        for t in &self.trade {
            out.extend([t.vwap, t.amount, t.large, t.small, t.count]);
        }
        out
    }

    /// Inverse of [`Minute::values`]; missing values stay NaN.
    pub fn from_values(values: &[f64]) -> Option<Self> {
        let mut v = values.iter().copied();
        let mut next = || v.next();
        let (ts, close) = (next()?, next()?);
        let mut side = || -> Option<BookSide> {
            let touch = next()?;
            let mut notional = [0.0; 5];
            for x in &mut notional {
                *x = next()?;
            }
            let levels = next()?;
            let bps_to = [next()?, next()?];
            let mut outer = [(0.0, 0.0); OUTER_LEVELS];
            for x in &mut outer {
                *x = (next()?, next()?);
            }
            Some(BookSide {
                touch,
                notional,
                levels,
                bps_to,
                outer,
                add: next()?,
                sub: next()?,
                add_count: next()?,
                sub_count: next()?,
                touch_add: next()?,
                touch_sub: next()?,
            })
        };
        let book = [side()?, side()?];
        let mut trade = || -> Option<TradeSide> {
            Some(TradeSide {
                vwap: next()?,
                amount: next()?,
                large: next()?,
                small: next()?,
                count: next()?,
            })
        };
        let trade = [trade()?, trade()?];
        if !ts.is_finite() || v.next().is_some() {
            return None;
        }
        Some(Self {
            ts: ts as i64,
            close,
            book,
            trade,
        })
    }

    pub fn fill_missing(&mut self, previous: Option<&Minute>) {
        fn state(value: &mut f64, previous: Option<f64>) {
            if !value.is_finite() {
                *value = previous.unwrap_or(f64::NAN);
            }
        }
        fn flow(value: &mut f64) {
            if !value.is_finite() {
                *value = 0.0;
            }
        }
        state(&mut self.close, previous.map(|p| p.close));
        for s in 0..2 {
            let old = previous.map(|p| p.book[s]);
            let b = &mut self.book[s];
            state(&mut b.touch, old.map(|o| o.touch));
            state(&mut b.levels, old.map(|o| o.levels));
            for i in 0..b.notional.len() {
                state(&mut b.notional[i], old.map(|o| o.notional[i]));
            }
            for i in 0..b.bps_to.len() {
                state(&mut b.bps_to[i], old.map(|o| o.bps_to[i]));
            }
            for i in 0..OUTER_LEVELS {
                state(&mut b.outer[i].0, old.map(|o| o.outer[i].0));
                state(&mut b.outer[i].1, old.map(|o| o.outer[i].1));
            }
            for v in [
                &mut b.add,
                &mut b.sub,
                &mut b.add_count,
                &mut b.sub_count,
                &mut b.touch_add,
                &mut b.touch_sub,
            ] {
                flow(v);
            }
            let t = &mut self.trade[s];
            state(&mut t.vwap, previous.map(|p| p.trade[s].vwap));
            for v in [&mut t.amount, &mut t.large, &mut t.small, &mut t.count] {
                flow(v);
            }
        }
    }
}

/// One side of a completed bar: stocks are minute means, flows are minute sums.
#[derive(Debug, Clone, Default)]
pub struct BarSide {
    pub all: f64,
    pub s1: f64,
    pub s2: f64,
    pub s3: f64,
    pub s4: f64,
    pub gt20: f64,
    pub gt50: f64,
    pub i50: f64,
    pub i100: f64,
    pub i100_q90: f64,
    pub n: f64,
    pub dlog_all: f64,
    pub dlog_n: f64,
    pub path: f64,
    pub add: f64,
    pub sub: f64,
    pub add_count: f64,
    pub sub_count: f64,
    pub wall: f64,
    pub wall_bps: f64,
    pub hhi: f64,
    pub com: f64,
    pub max_gap: f64,
    pub l20: [f64; OUTER_LEVELS],
    pub l20_logmean: [f64; OUTER_LEVELS],
    pub ltau_q10: f64,
    pub churn_cv: f64,
    // Buy trades on index 0, sell trades on index 1.
    pub amount: f64,
    pub large: f64,
    pub small: f64,
    pub count: f64,
    pub slip: f64,
}

#[derive(Debug, Clone, Default)]
pub struct Bar {
    pub day: i64,
    pub close: f64,
    pub ret: f64,
    pub side: [BarSide; 2],
    pub ltau_diff_med: f64,
    pub trade_hl_med: f64,
    pub imb12: f64,
    pub imb4: f64,
}

fn nz(value: f64) -> f64 {
    if value.is_nan() {
        0.0
    } else {
        value.max(0.0)
    }
}

/// `np.maximum(value, floor)`, which keeps NaN.
fn floor(value: f64, floor: f64) -> f64 {
    if value.is_nan() {
        value
    } else {
        value.max(floor)
    }
}

fn mean(values: impl Iterator<Item = f64>) -> f64 {
    let (sum, count) = values
        .filter(|v| !v.is_nan())
        .fold((0.0, 0u32), |(s, n), v| (s + v, n + 1));
    sum / f64::from(count)
}

struct Shell {
    all: f64,
    s1: f64,
    s2: f64,
    s3: f64,
    s4: f64,
    gt20: f64,
    gt50: f64,
    churn: f64,
    ltau: f64,
}

fn shell(b: &BookSide) -> Shell {
    let [b10, b20, b50, b100, all] = b.notional.map(nz);
    let add = (b.add - b.touch_add).max(0.0);
    let sub = (b.sub - b.touch_sub).max(0.0);
    let churn = 0.5 * (add + sub) + EPS;
    Shell {
        all,
        s1: (b20 - b10).max(0.0),
        s2: (b50 - b20).max(0.0),
        s3: (b100 - b50).max(0.0),
        s4: (all - b100).max(0.0),
        gt20: (all - b20).max(0.0),
        gt50: (all - b50).max(0.0),
        churn,
        ltau: (all + EPS).ln() - churn.ln(),
    }
}

/// Fold day-aligned contiguous minutes; an incomplete trailing bar is dropped.
pub fn fold(minutes: &[Minute], width: usize) -> Vec<Bar> {
    let mut bars: Vec<Bar> = Vec::with_capacity(minutes.len() / width);
    let mut last_stock = [(0.0, 0.0); 2];
    for block in minutes.chunks_exact(width) {
        let shells: Vec<[Shell; 2]> = block
            .iter()
            .map(|m| [shell(&m.book[0]), shell(&m.book[1])])
            .collect();
        let close = block[width - 1].close;
        let mut bar = Bar {
            day: block[0].ts.div_euclid(DAY_SECS),
            close,
            ..Default::default()
        };
        if let Some(previous) = bars.last().map(|b| b.close) {
            if close > 0.0 && previous > 0.0 && close.is_finite() && previous.is_finite() {
                bar.ret = close / previous.max(1e-9) - 1.0;
            }
        }
        for s in 0..2 {
            let side = side_bar(block, &shells, s);
            let end = (
                (shells[width - 1][s].all + 1.0).ln(),
                (nz(block[width - 1].book[s].levels) + 1.0).ln(),
            );
            bar.side[s] = side;
            if !bars.is_empty() {
                bar.side[s].dlog_all = end.0 - last_stock[s].0;
                bar.side[s].dlog_n = end.1 - last_stock[s].1;
            }
            last_stock[s] = end;
        }
        let differences: Vec<f64> = shells.iter().map(|x| x[0].ltau - x[1].ltau).collect();
        bar.ltau_diff_med = quantile(&differences, 0.5);
        let trade_hl: Vec<f64> = shells
            .iter()
            .zip(block)
            .map(|([bid, ask], minute)| {
                let [buy, sell] = minute.trade.map(|t| nz(t.amount) + 1.0);
                ((bid.all + 1.0) / sell).ln() - ((ask.all + 1.0) / buy).ln()
            })
            .collect();
        bar.trade_hl_med = quantile(&trade_hl, 0.5);
        bar.imb12 = mean(
            shells
                .iter()
                .map(|[b, a]| (b.s1 + b.s2 - a.s1 - a.s2) / (b.s1 + b.s2 + a.s1 + a.s2 + EPS)),
        );
        bar.imb4 = mean(
            shells
                .iter()
                .map(|[b, a]| (b.s4 - a.s4) / (b.s4 + a.s4 + EPS)),
        );
        bars.push(bar);
    }
    bars
}

fn side_bar(block: &[Minute], shells: &[[Shell; 2]], s: usize) -> BarSide {
    let width = block.len() as f64;
    let mut out = BarSide::default();
    let shell_mean = |f: fn(&Shell) -> f64| mean(shells.iter().map(|x| f(&x[s])));
    out.all = shell_mean(|x| x.all);
    out.s1 = shell_mean(|x| x.s1);
    out.s2 = shell_mean(|x| x.s2);
    out.s3 = shell_mean(|x| x.s3);
    out.s4 = shell_mean(|x| x.s4);
    out.gt20 = shell_mean(|x| x.gt20);
    out.gt50 = shell_mean(|x| x.gt50);
    out.i50 = mean(block.iter().map(|m| nz(m.book[s].bps_to[0])));
    let i100: Vec<f64> = block.iter().map(|m| nz(m.book[s].bps_to[1])).collect();
    out.i100 = mean(i100.iter().copied());
    out.i100_q90 = quantile(&i100, 0.9);
    out.n = mean(block.iter().map(|m| nz(m.book[s].levels)));
    let travelled: f64 = shells
        .windows(2)
        .map(|w| (w[1][s].gt50 - w[0][s].gt50).abs())
        .sum();
    out.path = (shells[shells.len() - 1][s].gt50 - shells[0][s].gt50) / (travelled + EPS);
    let ltau: Vec<f64> = shells.iter().map(|x| x[s].ltau).collect();
    out.ltau_q10 = quantile(&ltau, 0.1);
    let churn_mean = shell_mean(|x| x.churn);
    let churn_var = shells
        .iter()
        .map(|x| (x[s].churn - churn_mean).powi(2))
        .sum::<f64>()
        / width;
    out.churn_cv = churn_var.sqrt() / (churn_mean + EPS);

    let mut slip_amount = 0.0;
    let mut geometry: Vec<[f64; 5]> = Vec::with_capacity(block.len());
    let mut notionals: Vec<[f64; OUTER_LEVELS]> = Vec::with_capacity(block.len());
    for m in block {
        let b = &m.book[s];
        out.add += (b.add - b.touch_add).max(0.0);
        out.sub += (b.sub - b.touch_sub).max(0.0);
        out.add_count += b.add_count;
        out.sub_count += b.sub_count;
        let t = &m.trade[s];
        let amount = nz(t.amount);
        out.amount += amount;
        out.large += nz(t.large);
        out.small += nz(t.small);
        out.count += nz(t.count);
        let mid = floor(0.5 * (m.book[1].touch + m.book[0].touch), EPS);
        if t.vwap.is_finite() && t.vwap > 0.0 {
            let paid = if s == 0 { t.vwap - mid } else { mid - t.vwap };
            let slip = (paid / mid * 1e4).clamp(-50.0, 200.0);
            if !slip.is_nan() {
                slip_amount += slip * amount;
            }
        }
        let notional = b.outer.map(|(price, size)| floor(price * size, 0.0));
        let distance = b
            .outer
            .map(|(price, _)| ((price - mid).abs() * 1e4 / mid).clamp(0.0, 5000.0));
        let total = notional.iter().sum::<f64>() + EPS;
        let mut wall = 0;
        for i in 1..OUTER_LEVELS {
            if notional[i] > notional[wall] {
                wall = i;
            }
        }
        let gap = b
            .outer
            .windows(2)
            .map(|w| ((w[1].0 - w[0].0).abs() * 1e4 / mid).clamp(0.0, 2000.0))
            .fold(0.0, f64::max);
        geometry.push([
            notional[wall],
            distance[wall],
            notional.iter().map(|v| (v / total).powi(2)).sum(),
            notional
                .iter()
                .zip(distance)
                .map(|(v, d)| v / total * d)
                .sum(),
            gap,
        ]);
        notionals.push(notional);
    }
    out.slip = slip_amount / (out.amount + 1.0);
    let [wall, wall_bps, hhi, com, max_gap] =
        std::array::from_fn(|k| mean(geometry.iter().map(|g| g[k])));
    (out.wall, out.wall_bps, out.hhi, out.com, out.max_gap) = (wall, wall_bps, hhi, com, max_gap);
    out.l20 = std::array::from_fn(|k| {
        // The specification rounds each minute to f32 before averaging.
        mean(notionals.iter().map(|n| f64::from(n[k].ln_1p() as f32)))
    });
    out.l20_logmean = std::array::from_fn(|k| (mean(notionals.iter().map(|n| n[k])) + 1.0).ln());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::factor_pub::trade_flow_feature_pub::local_baseline::LocalBaselineAggregator;
    use mkt_parsers::msg::mkt_msg::Level;

    #[test]
    fn live_minutes_carry_outer_levels_and_update_counts() {
        let ladder = |start: f64, step: f64| -> Vec<Level> {
            (0..20)
                .map(|i| Level::from_values(start + step * f64::from(i), 2.0))
                .collect()
        };
        let mut aggregator = LocalBaselineAggregator::new();
        aggregator.enable_full_depth();
        aggregator.on_book(0, true, &ladder(100.0, -1.0), &ladder(101.0, 1.0));
        // Updates in two different five-second bars of the same minute.
        aggregator.on_book(1_000_000, false, &[Level::from_values(95.0, 5.0)], &[]);
        aggregator.on_book(30_000_000, false, &[Level::from_values(94.0, 1.0)], &[]);
        aggregator.on_trade(31_000_000, true, 101.0, 3.0);
        aggregator.flush_until_ms(60_000);
        let bars = aggregator.drain_sixty_second_bars();
        let minute = Minute::from_baseline(&bars[0]);
        assert_eq!(bars.len(), 1);
        assert_eq!((minute.book[0].touch, minute.book[1].touch), (100.0, 101.0));
        assert_eq!(minute.book[0].outer[0], (95.0, 5.0));
        assert_eq!(minute.book[1].outer[14], (120.0, 2.0));
        assert_eq!(
            (minute.book[0].add_count, minute.book[0].sub_count),
            (1.0, 1.0)
        );
        assert_eq!((minute.book[0].add, minute.book[0].sub), (285.0, 94.0));
        assert_eq!(
            (minute.trade[0].amount, minute.trade[0].count),
            (303.0, 1.0)
        );
        // No sell trade yet: the price is missing rather than zero.
        assert!(minute.trade[1].vwap.is_nan());
        assert_eq!(minute.values().len(), Minute::columns().len());
    }
}
