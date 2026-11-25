use anyhow::Result;
use log::{info, warn};

use super::super::factor_value_hub::EnvironmentSignalResult;
use super::super::inline_volatility::INLINE_VOLATILITY_MIN_SAMPLES;
use super::super::mkt_channel::MktChannel;
use super::super::symbol_list::SymbolList;
use super::from_key::build_from_key;
use super::state::{MmDecisionState, MmOpenPublishStats};
use mkt_parsers::symbol_match::normalize_symbol_for_whitelist;
use order_common::TradingVenue;
use quote_plan::open_quote_plan::build_mm_open_quote_plan;
use runtime_common::symbol_util::normalize_symbol_for_venue;
use runtime_common::time_util::get_timestamp_us;
use signal_common::trade_signal::SignalType;

const MM_NEUTRAL_RETURN_SCORE: f64 = 0.0;
const MM_NEUTRAL_RETURN_QUANTILE: f64 = 0.5;

pub(crate) struct MmOpenDecision {
    _private: (),
}

fn mm_open_blocked_by_environment(
    enable_environment_model: bool,
    environment_signal: &EnvironmentSignalResult,
) -> bool {
    enable_environment_model && !environment_signal.allow_open
}

fn tradecount_threshold_symbol_key(symbol: &str, hedge_venue: TradingVenue) -> String {
    normalize_symbol_for_venue(symbol, hedge_venue)
}

impl MmOpenDecision {
    pub(crate) fn new() -> Self {
        Self { _private: () }
    }

    fn emit_for_symbol(
        &mut self,
        state: &mut MmDecisionState,
        symbol: &str,
        now_us: i64,
    ) -> Result<MmOpenEvalResult> {
        let symbol_key = normalize_symbol_for_whitelist(symbol, TradingVenue::OkexFutures);
        let clock_shift_ms = state.clock_shift_for_symbol(symbol);
        let open_quote = match MktChannel::instance().get_quote(symbol, state.open_venue) {
            Some(quote) => quote,
            None => {
                return Ok(MmOpenEvalResult::skipped(
                    &symbol_key,
                    clock_shift_ms,
                    "missing_open_quote",
                    None,
                    None,
                    None,
                    None,
                ))
            }
        };

        let volatility_lookup = state
            .factor_value_hub
            .lookup_factor_value(symbol, state.hedge_venue);
        let Some(volatility) = volatility_lookup
            .target_factor_value
            .filter(|v| v.is_finite())
        else {
            return Ok(MmOpenEvalResult::skipped(
                &symbol_key,
                clock_shift_ms,
                &format!("missing_volatility({})", volatility_lookup.note),
                None,
                None,
                None,
                None,
            ));
        };
        let open_volatility_snapshot =
            state.snapshot_open_volatility(&volatility_lookup.symbol_key, volatility);
        if state.enable_volatility_limit {
            let Some(open_volatility_threshold) = open_volatility_snapshot.threshold else {
                return Ok(MmOpenEvalResult::skipped(
                    &symbol_key,
                    clock_shift_ms,
                    &format!(
                        "volatility_threshold_warming_up(samples={} min_samples={} percentile={:.2})",
                        open_volatility_snapshot.sample_count,
                        INLINE_VOLATILITY_MIN_SAMPLES,
                        open_volatility_snapshot.percentile
                    ),
                    None,
                    Some(volatility),
                    None,
                    None,
                ));
            };
            if volatility > open_volatility_threshold {
                warn!(
                    "MmDecision: MMOpen blocked by inline volatility threshold symbol={} current={:.8} threshold={:.8} samples={} percentile={:.2} last_recompute_tp_ms={:?}",
                    symbol_key,
                    open_volatility_snapshot.current,
                    open_volatility_threshold,
                    open_volatility_snapshot.sample_count,
                    open_volatility_snapshot.percentile,
                    open_volatility_snapshot.last_recompute_tp_ms
                );
                return Ok(MmOpenEvalResult::skipped(
                    &symbol_key,
                    clock_shift_ms,
                    &format!(
                        "volatility_limited(current={:.8}>threshold={:.8},samples={},percentile={:.2},last_recompute_tp_ms={})",
                        open_volatility_snapshot.current,
                        open_volatility_threshold,
                        open_volatility_snapshot.sample_count,
                        open_volatility_snapshot.percentile,
                        open_volatility_snapshot.last_recompute_tp_ms.unwrap_or_default()
                    ),
                    None,
                    Some(volatility),
                    None,
                    None,
                ));
            }
        }

        let tradecount = state
            .factor_value_hub
            .latest_tradecount_mean(symbol, state.hedge_venue);
        if state.enable_tradecount_limit {
            let tradecount_symbol_key = tradecount_threshold_symbol_key(symbol, state.hedge_venue);
            let tradecount_snapshot = state
                .snapshot_open_tradecount(&tradecount_symbol_key, tradecount.unwrap_or_default());
            let Some(tradecount_threshold) = tradecount_snapshot.threshold else {
                return Ok(MmOpenEvalResult::skipped(
                    &symbol_key,
                    clock_shift_ms,
                    &format!(
                        "tradecount_threshold_warming_up(samples={} min_samples={} percentile={:.2})",
                        tradecount_snapshot.sample_count,
                        INLINE_VOLATILITY_MIN_SAMPLES,
                        tradecount_snapshot.percentile
                    ),
                    None,
                    Some(volatility),
                    None,
                    tradecount,
                ));
            };
            if let Some(current_tradecount) = tradecount.filter(|v| v.is_finite()) {
                if current_tradecount >= tradecount_threshold {
                    return Ok(MmOpenEvalResult::skipped(
                        &symbol_key,
                        clock_shift_ms,
                        &format!(
                            "tradecount_blocked(current={:.8}>=threshold={:.8},samples={},percentile={:.2},last_recompute_tp_ms={})",
                            current_tradecount,
                            tradecount_threshold,
                            tradecount_snapshot.sample_count,
                            tradecount_snapshot.percentile,
                            tradecount_snapshot.last_recompute_tp_ms.unwrap_or_default()
                        ),
                        None,
                        Some(volatility),
                        None,
                        Some(current_tradecount),
                    ));
                }
            } else {
                return Ok(MmOpenEvalResult::skipped(
                    &symbol_key,
                    clock_shift_ms,
                    "missing_tradecount_ipc_snapshot",
                    None,
                    Some(volatility),
                    None,
                    tradecount,
                ));
            }
        }

        let return_score = MM_NEUTRAL_RETURN_SCORE;
        let return_qtl = Some(MM_NEUTRAL_RETURN_QUANTILE);
        let open_return_threshold = None;
        let prediction_side = None;

        let environment_signal = state.evaluate_environment_signal(&symbol_key, symbol, now_us);
        if mm_open_blocked_by_environment(state.enable_environment_model, &environment_signal) {
            return Ok(MmOpenEvalResult::skipped(
                &symbol_key,
                clock_shift_ms,
                &format!("environment_blocked({})", environment_signal.note),
                Some(return_score),
                Some(volatility),
                Some(environment_signal),
                tradecount,
            ));
        }
        let from_key = build_from_key(
            now_us,
            return_qtl,
            open_return_threshold,
            Some(volatility),
            &environment_signal,
        );

        let plan = match build_mm_open_quote_plan(
            quote_plan::Venue::try_from(state.open_venue).map_err(anyhow::Error::msg)?,
            symbol,
            open_quote,
            state.resolve_order_amount_u(symbol),
            state.open_orders_per_round,
            state.open_order_ttl_us,
            volatility,
            state.open_buy_vol_scale,
            state.open_sell_vol_scale,
            state.resolve_open_offset_lower(symbol),
            now_us,
            &state.open_min_qty_table,
        ) {
            Ok(plan) => plan,
            Err(err) => {
                warn!(
                    "MmDecision: build open quote plan failed symbol={} err={}",
                    symbol_key, err
                );
                return Ok(MmOpenEvalResult::skipped(
                    &symbol_key,
                    clock_shift_ms,
                    &format!("build_plan_failed({err})"),
                    Some(return_score),
                    Some(volatility),
                    Some(environment_signal),
                    tradecount,
                ));
            }
        };

        let publish_stats = state.publish_mm_open_plan(now_us, &plan, &from_key, prediction_side);
        info!(
            "{} clock_shift_ms={}",
            publish_stats.breakdown_line(&symbol_key, prediction_side),
            clock_shift_ms
        );

        if publish_stats.sent > 0 {
            let side_text = match prediction_side {
                Some(side) => side.as_str(),
                None => "both",
            };
            info!(
                "MmDecision: MMOpen symbol={} clock_shift_ms={} side={} buy={} sell={} score={:.6}",
                symbol_key,
                clock_shift_ms,
                side_text,
                publish_stats.sent_buy,
                publish_stats.sent_sell,
                return_score,
            );
            Ok(MmOpenEvalResult::emitted(
                &symbol_key,
                clock_shift_ms,
                &format!(
                    "emitted(sent={} buy={} sell={})",
                    publish_stats.sent, publish_stats.sent_buy, publish_stats.sent_sell
                ),
                Some(return_score),
                Some(volatility),
                Some(environment_signal),
                tradecount,
                SignalType::MMOpen,
            ))
        } else {
            Ok(MmOpenEvalResult::skipped(
                &symbol_key,
                clock_shift_ms,
                &publish_failure_reason(&publish_stats),
                Some(return_score),
                Some(volatility),
                Some(environment_signal),
                tradecount,
            ))
        }
    }

    pub(crate) fn process_interval(&mut self, state: &mut MmDecisionState) {
        let now_us = get_timestamp_us();
        let symbols = state.due_open_symbols(now_us, SymbolList::instance().get_online_symbols());
        if symbols.is_empty() {
            return;
        }

        if let Some(reason) = state.mm_open_time_block_reason(now_us) {
            let results: Vec<MmOpenEvalResult> = symbols
                .into_iter()
                .map(|symbol| {
                    let symbol_key =
                        normalize_symbol_for_whitelist(&symbol, TradingVenue::OkexFutures);
                    let clock_shift_ms = state.clock_shift_for_symbol(&symbol);
                    MmOpenEvalResult::skipped(
                        &symbol_key,
                        clock_shift_ms,
                        &reason,
                        None,
                        None,
                        None,
                        None,
                    )
                })
                .collect();
            if results.is_empty() {
                info!(
                    "MmDecision: MMOpen blocked by {} (no online symbols)",
                    reason
                );
            } else {
                log_interval_summary(state, &results);
            }
            return;
        }

        let mut results = Vec::new();
        for symbol in symbols {
            match self.emit_for_symbol(state, &symbol, now_us) {
                Ok(result) => results.push(result),
                Err(err) => {
                    let symbol_key =
                        normalize_symbol_for_whitelist(&symbol, TradingVenue::OkexFutures);
                    let clock_shift_ms = state.clock_shift_for_symbol(&symbol);
                    warn!(
                        "MmDecision: MMOpen evaluate failed symbol={} err={:#}",
                        symbol_key, err
                    );
                    results.push(MmOpenEvalResult::skipped(
                        &symbol_key,
                        clock_shift_ms,
                        &format!("evaluate_failed({})", err.root_cause()),
                        None,
                        None,
                        None,
                        None,
                    ));
                }
            }
        }

        log_interval_summary(state, &results);
    }
}

#[derive(Debug, Clone)]
struct MmOpenEvalResult {
    symbol: String,
    clock_shift_ms: u64,
    result: &'static str,
    reason: String,
    return_score: Option<f64>,
    volatility: Option<f64>,
    tradecount: Option<f64>,
    vol_tr: Option<f64>,
    env_note: String,
    env_score: Option<f64>,
    env_threshold: Option<f64>,
    signal_type: Option<SignalType>,
}

impl MmOpenEvalResult {
    fn skipped(
        symbol: &str,
        clock_shift_ms: u64,
        reason: &str,
        return_score: Option<f64>,
        volatility: Option<f64>,
        env: Option<EnvironmentSignalResult>,
        tradecount: Option<f64>,
    ) -> Self {
        let (env_note, env_score, env_threshold) = env_fields(env.as_ref());
        Self {
            symbol: symbol.to_string(),
            clock_shift_ms,
            result: "skip",
            reason: reason.to_string(),
            return_score,
            volatility,
            tradecount,
            vol_tr: extract_vol_tr(reason),
            env_note,
            env_score,
            env_threshold,
            signal_type: None,
        }
    }

    fn emitted(
        symbol: &str,
        clock_shift_ms: u64,
        reason: &str,
        return_score: Option<f64>,
        volatility: Option<f64>,
        env: Option<EnvironmentSignalResult>,
        tradecount: Option<f64>,
        signal_type: SignalType,
    ) -> Self {
        let (env_note, env_score, env_threshold) = env_fields(env.as_ref());
        Self {
            symbol: symbol.to_string(),
            clock_shift_ms,
            result: "emit",
            reason: reason.to_string(),
            return_score,
            volatility,
            tradecount,
            vol_tr: extract_vol_tr(reason),
            env_note,
            env_score,
            env_threshold,
            signal_type: Some(signal_type),
        }
    }
}

fn extract_vol_tr(reason: &str) -> Option<f64> {
    let key = "threshold=";
    let start = reason.find(key)? + key.len();
    let rest = &reason[start..];
    let end = rest.find([',', ')']).unwrap_or(rest.len());
    rest[..end].trim().parse::<f64>().ok()
}

fn env_fields(env: Option<&EnvironmentSignalResult>) -> (String, Option<f64>, Option<f64>) {
    match env {
        Some(value) => (value.note.clone(), value.score, value.threshold),
        None => ("-".to_string(), None, None),
    }
}

fn publish_failure_reason(stats: &MmOpenPublishStats) -> String {
    if stats.prepared_levels == 0 {
        if stats.zero_quantized_levels > 0 && stats.tlen_filtered_levels > 0 {
            format!(
                "all_levels_filtered(mixed_reasons zero_quantized={} tlen_filtered={})",
                stats.zero_quantized_levels, stats.tlen_filtered_levels
            )
        } else if stats.tlen_filtered_levels > 0 {
            format!(
                "all_levels_filtered_by_tlen_gate(tlen_filtered={})",
                stats.tlen_filtered_levels
            )
        } else if stats.zero_quantized_levels > 0 {
            format!(
                "all_levels_filtered_by_quantization(zero_quantized={})",
                stats.zero_quantized_levels
            )
        } else {
            "all_levels_filtered(prepared=0 zero_quantized=0 tlen_filtered=0)".to_string()
        }
    } else if stats.publish_failures >= stats.prepared_levels {
        format!(
            "publish_failed_all(prepared={} failures={})",
            stats.prepared_levels, stats.publish_failures
        )
    } else {
        format!(
            "no_level_emitted(prepared={} zero_quantized={} tlen_filtered={} failures={})",
            stats.prepared_levels,
            stats.zero_quantized_levels,
            stats.tlen_filtered_levels,
            stats.publish_failures
        )
    }
}

fn format_opt_f64(value: Option<f64>) -> String {
    match value {
        Some(v) if v.is_finite() => format!("{v:.6}"),
        _ => "-".to_string(),
    }
}

fn truncate_cell(value: &str, max_chars: usize) -> String {
    let mut chars = value.chars();
    let truncated: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() && max_chars > 0 {
        let keep = max_chars.saturating_sub(1);
        let head: String = value.chars().take(keep).collect();
        format!("{head}…")
    } else {
        truncated
    }
}

fn pad_cell(value: &str, width: usize) -> String {
    let clipped = truncate_cell(value, width);
    format!("{clipped:<width$}")
}

fn build_rule(widths: &[usize], left: char, mid: char, right: char) -> String {
    let mut out = String::new();
    out.push(left);
    for (idx, width) in widths.iter().enumerate() {
        out.push_str(&"─".repeat(width.saturating_add(2)));
        if idx + 1 == widths.len() {
            out.push(right);
        } else {
            out.push(mid);
        }
    }
    out
}

fn format_mm_open_eval_table(results: &[MmOpenEvalResult]) -> String {
    let widths = [14usize, 8, 6, 10, 10, 12, 10, 12, 12, 28, 44];
    let headers = [
        "symbol", "shift_ms", "result", "ret", "vol", "tradecnt", "vol_tr", "pnlu", "pnlu_thr",
        "env_note", "reason",
    ];
    let mut lines = Vec::new();
    lines.push(build_rule(&widths, '┌', '┬', '┐'));
    let header_cells: Vec<String> = headers
        .iter()
        .zip(widths.iter())
        .map(|(header, width)| pad_cell(header, *width))
        .collect();
    lines.push(format!(
        "│ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │",
        header_cells[0],
        header_cells[1],
        header_cells[2],
        header_cells[3],
        header_cells[4],
        header_cells[5],
        header_cells[6],
        header_cells[7],
        header_cells[8],
        header_cells[9],
        header_cells[10],
    ));
    lines.push(build_rule(&widths, '├', '┼', '┤'));
    for item in results {
        let signal_hint = match item.signal_type {
            Some(SignalType::MMOpen) => "emit",
            _ => item.result,
        };
        lines.push(format!(
            "│ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │ {} │",
            pad_cell(&item.symbol, widths[0]),
            pad_cell(&item.clock_shift_ms.to_string(), widths[1]),
            pad_cell(signal_hint, widths[2]),
            pad_cell(&format_opt_f64(item.return_score), widths[3]),
            pad_cell(&format_opt_f64(item.volatility), widths[4]),
            pad_cell(&format_opt_f64(item.tradecount), widths[5]),
            pad_cell(&format_opt_f64(item.vol_tr), widths[6]),
            pad_cell(&format_opt_f64(item.env_score), widths[7]),
            pad_cell(&format_opt_f64(item.env_threshold), widths[8]),
            pad_cell(&item.env_note, widths[9]),
            pad_cell(&item.reason, widths[10]),
        ));
    }
    lines.push(build_rule(&widths, '└', '┴', '┘'));
    lines.join("\n")
}

fn log_interval_summary(state: &MmDecisionState, results: &[MmOpenEvalResult]) {
    if results.is_empty() {
        return;
    }

    let evaluated = results.len();
    let emitted = results.iter().filter(|item| item.result == "emit").count();
    let skipped = evaluated.saturating_sub(emitted);
    let shift_summary = results
        .iter()
        .map(|item| format!("{}:{}", item.symbol, item.clock_shift_ms))
        .collect::<Vec<_>>()
        .join(",");
    info!(
        "MmDecision: MMOpen interval summary interval_ms={} max_clock_shift_ms={} due_clock_shifts=[{}] evaluated={} emitted_symbols={} skipped_symbols={} environment_gate_enabled={}",
        state.order_interval_ms,
        state.clock_shift_ms,
        shift_summary,
        evaluated,
        emitted,
        skipped,
        state.enable_environment_model
    );

    let max_rows = 16usize;
    let shown = results.len().min(max_rows);
    info!(
        "MmDecision: MMOpen interval detail table{}\n{}",
        if results.len() > max_rows {
            format!(" (showing first {} of {})", shown, results.len())
        } else {
            String::new()
        },
        format_mm_open_eval_table(&results[..shown])
    );
}

#[cfg(test)]
mod tests {
    use super::{
        mm_open_blocked_by_environment, publish_failure_reason, tradecount_threshold_symbol_key,
    };
    use crate::factor_value_hub::{EnvironmentSignalResult, EnvironmentSignalSource};
    use crate::mm_decision::state::MmOpenPublishStats;
    use mkt_parsers::symbol_match::normalize_symbol_for_whitelist;
    use order_common::TradingVenue;

    fn sample_environment_signal(allow_open: bool) -> EnvironmentSignalResult {
        EnvironmentSignalResult {
            source: EnvironmentSignalSource::PnluFallback,
            allow_open,
            class_label: if allow_open { 1 } else { 0 },
            service_name: None,
            symbol_key: "DOGEUSDT".to_string(),
            score: Some(0.00216925),
            score_quantile: None,
            threshold: Some(0.00234964),
            note: "pnlu_fallback:test".to_string(),
        }
    }

    #[test]
    fn mm_open_is_blocked_when_environment_disallows_open() {
        assert!(mm_open_blocked_by_environment(
            true,
            &sample_environment_signal(false)
        ));
    }

    #[test]
    fn mm_open_is_allowed_when_environment_allows_open() {
        assert!(!mm_open_blocked_by_environment(
            true,
            &sample_environment_signal(true)
        ));
    }

    #[test]
    fn mm_open_ignores_environment_block_when_disabled() {
        assert!(!mm_open_blocked_by_environment(
            false,
            &sample_environment_signal(false)
        ));
    }

    #[test]
    fn publish_failure_reason_distinguishes_tlen_only_filtering() {
        let stats = MmOpenPublishStats {
            prepared_levels: 0,
            zero_quantized_levels: 0,
            tlen_filtered_levels: 4,
            ..Default::default()
        };
        assert_eq!(
            publish_failure_reason(&stats),
            "all_levels_filtered_by_tlen_gate(tlen_filtered=4)"
        );
    }

    #[test]
    fn publish_failure_reason_distinguishes_quantization_only_filtering() {
        let stats = MmOpenPublishStats {
            prepared_levels: 0,
            zero_quantized_levels: 3,
            tlen_filtered_levels: 0,
            ..Default::default()
        };
        assert_eq!(
            publish_failure_reason(&stats),
            "all_levels_filtered_by_quantization(zero_quantized=3)"
        );
    }

    #[test]
    fn publish_failure_reason_distinguishes_mixed_filtering() {
        let stats = MmOpenPublishStats {
            prepared_levels: 0,
            zero_quantized_levels: 2,
            tlen_filtered_levels: 5,
            ..Default::default()
        };
        assert_eq!(
            publish_failure_reason(&stats),
            "all_levels_filtered(mixed_reasons zero_quantized=2 tlen_filtered=5)"
        );
    }

    #[test]
    fn tradecount_threshold_key_matches_trade_flow_sampling_key() {
        assert_eq!(
            tradecount_threshold_symbol_key("BTCUSDT", TradingVenue::OkexFutures),
            "BTC-USDT-SWAP"
        );
        assert_eq!(
            normalize_symbol_for_whitelist("BTCUSDT", TradingVenue::OkexFutures),
            "BTCUSDT"
        );
        assert_eq!(
            tradecount_threshold_symbol_key("BTC-USDT-SWAP", TradingVenue::BinanceFutures),
            "BTCUSDT"
        );
    }
}
