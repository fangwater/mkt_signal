//! Domestic futures time-series factors. Windows count input bars.

use super::app::{CnDepthStats5, CN_DEPTH_LEVELS};
use super::math::finite_opt;
use super::view::CnSeries;

pub(super) fn book_quantity_entropy_and_imbalance(depth: &CnDepthStats5) -> (f64, f64) {
    let total_bid5 = depth.sum_bid_amount(CN_DEPTH_LEVELS);
    let total_ask5 = depth.sum_ask_amount(CN_DEPTH_LEVELS);
    let total = total_bid5 + total_ask5;
    let complete_book = depth.ask_price(0) >= depth.bid_price(0)
        && depth.bids.iter().chain(&depth.asks).all(|level| {
            level.price.is_finite()
                && level.price > 0.
                && level.amount.is_finite()
                && level.amount >= 0.
        });
    if complete_book && total.is_finite() && total > 0. {
        let entropy = depth
            .bids
            .iter()
            .zip(&depth.asks)
            .map(|(bid, ask)| (bid.amount + ask.amount) / total)
            .filter(|share| *share > 0.)
            .map(|share| -share * share.ln())
            .sum::<f64>()
            / (CN_DEPTH_LEVELS as f64).ln();
        (entropy, (total_bid5 - total_ask5) / total)
    } else {
        (f64::NAN, f64::NAN)
    }
}

/// Pearson correlation over a complete window. These formulas require both
/// population variances to exceed 1e-18; a constant input has no score.
fn strict_correlation(
    len: usize,
    window: usize,
    pair: impl Fn(usize) -> Option<(f64, f64)>,
) -> Option<f64> {
    let start = len.checked_sub(window)?;
    let (mut mean_x, mut mean_y) = (0., 0.);
    let (mut xx, mut yy, mut xy) = (0., 0., 0.);
    for i in start..len {
        let (x, y) = pair(i)?;
        if !x.is_finite() || !y.is_finite() {
            return None;
        }
        let count = (i - start + 1) as f64;
        let dx = x - mean_x;
        let dy = y - mean_y;
        mean_x += dx / count;
        mean_y += dy / count;
        xx += dx * (x - mean_x);
        yy += dy * (y - mean_y);
        xy += dx * (y - mean_y);
    }
    let minimum = window as f64 * 1e-18;
    (xx > minimum && yy > minimum).then(|| xy / (xx.sqrt() * yy.sqrt()))
}

fn close_log_return(s: &CnSeries<'_>, i: usize) -> Option<f64> {
    let previous = s.close[i.checked_sub(1)?];
    let close = s.close[i];
    (previous > 0. && close > 0.).then(|| (close / previous).ln())
}

fn return_correlation(
    s: &CnSeries<'_>,
    window: usize,
    value: impl Fn(usize) -> Option<f64>,
) -> Option<f64> {
    strict_correlation(s.close.len(), window, |i| {
        Some((value(i)?, close_log_return(s, i)?))
    })
}

fn direction(value: f64) -> f64 {
    if value == 0. {
        0.
    } else {
        value.signum()
    }
}

pub(super) fn compute_bk20_ent_acf240(s: &CnSeries<'_>) -> Option<f64> {
    let entropy = &s.book_quantity_entropy5;
    strict_correlation(entropy.len(), 240, |i| {
        Some((entropy[i], entropy[i.checked_sub(1)?]))
    })
}

pub(super) fn compute_lv4_imb_signcorr60(s: &CnSeries<'_>) -> Option<f64> {
    return_correlation(s, 60, |i| {
        let bid = s.outer_bid_amount[i];
        let ask = s.outer_ask_amount[i];
        let valid = s.spread[i] >= 0.
            && s.outer_bid_price[i] > 0.
            && s.outer_ask_price[i] > 0.
            && bid.is_finite()
            && ask.is_finite()
            && bid + ask > 0.;
        valid.then(|| direction((bid - ask) / (bid + ask)))
    })
}

pub(super) fn compute_fl_mshare_mean90(s: &CnSeries<'_>) -> Option<f64> {
    let end = s.amount.len();
    let mut sum = 0.;
    for i in end.checked_sub(90)?..end {
        let amount = s.amount[i];
        if !amount.is_finite() || amount == 0. {
            return None;
        }
        sum += s.medium_order[i] / amount;
    }
    finite_opt(Some(sum / 90.))
}

pub(super) fn compute_c_px_vwap_bk20_qty_w240(s: &CnSeries<'_>) -> Option<f64> {
    strict_correlation(s.close.len(), 240, |i| {
        let close = s.close[i];
        let vwap = s.vwap[i];
        (close > 0. && vwap.is_finite() && vwap > 0.)
            .then(|| (close / vwap - 1., s.book_quantity_imbalance5[i]))
    })
}

pub(super) fn compute_px_gap_lead15(s: &CnSeries<'_>) -> Option<f64> {
    return_correlation(s, 15, |i| {
        let previous = i.checked_sub(1)?;
        let before = s.close[previous.checked_sub(1)?];
        (before.is_finite() && before > 0.).then(|| s.open[previous] / before - 1.)
    })
}

fn shadow_sign(s: &CnSeries<'_>, i: usize, upper: bool) -> Option<f64> {
    let (open, close, high, low) = (s.open[i], s.close[i], s.high[i], s.low[i]);
    let range = high - low;
    if !open.is_finite() || !close.is_finite() || !range.is_finite() || range <= 0. {
        return None;
    }
    let shadow = if upper {
        high - open.max(close)
    } else {
        open.min(close) - low
    };
    Some(direction(shadow / range))
}

pub(super) fn compute_px_upper_signcorr240(s: &CnSeries<'_>) -> Option<f64> {
    return_correlation(s, 240, |i| shadow_sign(s, i, true))
}

pub(super) fn compute_px_lower_signcorr15(s: &CnSeries<'_>) -> Option<f64> {
    return_correlation(s, 15, |i| shadow_sign(s, i, false))
}

pub(super) fn compute_px_cloc_corr60(s: &CnSeries<'_>) -> Option<f64> {
    return_correlation(s, 60, |i| {
        let range = s.high[i] - s.low[i];
        (range.is_finite() && range > 0.).then(|| (s.close[i] - s.low[i]) / range)
    })
}
