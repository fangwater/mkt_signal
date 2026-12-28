//! Depth-book features for the original CTA per-factor position engine.
//! Rules have independent identities even when they share a raw feature.
pub mod bars;
pub mod config;
mod features;
pub mod live;
mod stats;

use crate::cta_factor_calc::{
    config::{Interval, Parameters},
    engine::{FactorPoint, Field, Nq, Transform},
};
use anyhow::{ensure, Context, Result};
use bars::{fold, Minute, DAY_SECS, MINUTE_SECS};
use features::Features;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Original Top6 minute history. S41 profiles set their own longer lookback.
pub const HISTORY_DAYS: usize = 110;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
pub enum Frequency {
    #[serde(rename = "5m")]
    M5,
    #[serde(rename = "15m")]
    M15,
    #[serde(rename = "1h")]
    H1,
}

impl Frequency {
    pub fn minutes(self) -> usize {
        match self {
            Self::M5 => 5,
            Self::M15 => 15,
            Self::H1 => 60,
        }
    }

    pub fn interval(self) -> Interval {
        match self {
            Self::M5 => Interval::FiveMinutes,
            Self::M15 => Interval::FifteenMinutes,
            Self::H1 => Interval::Hour,
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct FactorRule {
    #[serde(rename = "因子")]
    pub name: String,
    #[serde(rename = "符号")]
    pub sign: i8,
    #[serde(rename = "频率")]
    pub frequency: Frequency,
    #[serde(default)]
    pub nq: Option<String>,
    #[serde(rename = "特征")]
    pub feature: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct SymbolRules {
    #[serde(rename = "条数")]
    pub count: usize,
    #[serde(rename = "因子")]
    pub factors: Vec<FactorRule>,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct FactorBook {
    #[serde(rename = "组合")]
    pub symbols: BTreeMap<String, SymbolRules>,
}

impl FactorBook {
    pub fn parse(text: &str) -> Result<Self> {
        let book: Self = serde_json::from_str(text).context("parse Perp book")?;
        for (symbol, rules) in &book.symbols {
            ensure!(
                !rules.factors.is_empty() && rules.count == rules.factors.len(),
                "{symbol}: factor count does not match the list"
            );
            let mut names = BTreeSet::new();
            for rule in &rules.factors {
                ensure!(
                    !rule.feature.is_empty() && names.insert(rule.name.to_ascii_lowercase()),
                    "{symbol}: invalid or duplicate rule {}",
                    rule.name
                );
                ensure!(
                    matches!(rule.sign, -1 | 1),
                    "{symbol} {}: invalid sign",
                    rule.name
                );
            }
        }
        Ok(book)
    }
}

fn field(values: &[f64], interval: Interval) -> Field {
    let params = Parameters::for_interval(interval, false);
    let mut transform = Transform::new(&params, interval);
    // A dense trailing window determines all ranked scores. With gaps,
    // replay the full input to preserve the normalizer's last valid score.
    let tail = &values[values
        .len()
        .saturating_sub(params.normalize_window + params.rank_window)..];
    let input = if tail.iter().all(|x| x.is_finite()) {
        tail
    } else {
        values
    };
    let mut last = Field::default();
    for &v in input {
        last = transform.observe(v.is_finite().then_some(v), true);
    }
    last
}

fn point_id(symbol: &str, interval: Interval, factor: &str) -> String {
    format!(
        "binance-futures-{}-{}-{}",
        symbol.to_ascii_lowercase(),
        interval.name(),
        factor.to_ascii_lowercase()
    )
}

/// Only the latest closed bar is observable. Warm-up feeds the feature and
/// percentile windows, never the trading state machine.
fn factor_points(
    symbol: &str,
    minutes: &[Minute],
    rules: &[FactorRule],
) -> Result<BTreeMap<String, FactorPoint>> {
    let first = minutes.first().context("no Perp minutes")?;
    ensure!(
        first.ts.rem_euclid(DAY_SECS) == 0,
        "Perp history must start at a UTC day boundary"
    );
    ensure!(
        minutes.windows(2).all(|w| w[1].ts - w[0].ts == MINUTE_SECS),
        "Perp minutes are not contiguous"
    );

    let mut out = BTreeMap::new();
    for frequency in [Frequency::M5, Frequency::M15, Frequency::H1] {
        if !rules.iter().any(|r| r.frequency == frequency) {
            continue;
        }
        let interval = frequency.interval();
        let width = frequency.minutes();
        let bars = fold(minutes, width);
        ensure!(!bars.is_empty(), "no completed Perp {width}m bar");
        let ts_ms = (first.ts + (bars.len() * width) as i64 * MINUTE_SECS) * 1000;
        let mut features = Features::new(&bars, width);
        let mut fields = HashMap::new();
        for rule in rules.iter().filter(|r| r.frequency == frequency) {
            let value = match fields.entry(rule.feature.as_str()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(field(&features.series(&rule.feature)?, interval))
                }
            };
            let factor_id = point_id(symbol, interval, &rule.name);
            out.insert(
                factor_id.clone(),
                FactorPoint {
                    factor_id,
                    ts_ms,
                    fields: BTreeMap::from([("value".into(), value.clone())]),
                },
            );
        }
        // Keep the same-bar NQ available for edits, independent of factor signs.
        let params = Parameters::for_interval(interval, true);
        let mut nq = Nq::new(&params);
        let mut fields = BTreeMap::new();
        for block in minutes.chunks_exact(width) {
            let [bid, ask] = block[width - 1].book.map(|b| b.touch);
            let mid = (bid > 0.0 && ask >= bid).then_some((bid + ask) * 0.5);
            fields = nq.observe(mid);
        }
        let factor_id = point_id(symbol, interval, "nq");
        out.insert(
            factor_id.clone(),
            FactorPoint {
                factor_id,
                ts_ms,
                fields,
            },
        );
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::bars::{BookSide, TradeSide, OUTER_LEVELS};
    use super::*;

    const BOOK: &str = include_str!("../../../config/cta_perp/top6_symbol_deploy.json");

    fn synthetic(days: usize) -> Vec<Minute> {
        (0..days * 1440)
            .map(|i| {
                let t = i as f64;
                let wave = |period: f64| (t / period).sin();
                let mid = 100.0 + 3.0 * wave(900.0) + 0.2 * wave(7.0);
                let book = [0, 1].map(|s| {
                    let sign = if s == 0 { -1.0 } else { 1.0 };
                    let size = 1e5 * (1.5 + wave(311.0 + 40.0 * s as f64) + 0.3 * wave(5.0));
                    BookSide {
                        touch: mid + sign * 0.01,
                        notional: [1.0, 2.0, 4.0, 7.0, 20.0].map(|k| k * size),
                        levels: 500.0 + 50.0 * wave(97.0),
                        bps_to: [1.0, 2.0].map(|k| k + 0.5 * wave(61.0)),
                        outer: std::array::from_fn(|k| {
                            let step = 0.01 * (k + 6) as f64;
                            (mid + sign * step, 50.0 + 20.0 * wave(13.0 + k as f64))
                        }),
                        add: size,
                        sub: size * (1.0 + 0.2 * wave(29.0)),
                        add_count: 300.0 + 30.0 * wave(41.0),
                        sub_count: 310.0,
                        touch_add: 0.2 * size,
                        touch_sub: 0.1 * size,
                    }
                });
                let trade = [0, 1].map(|s| TradeSide {
                    vwap: mid + 0.02 * wave(17.0),
                    amount: 1e4 * (1.5 + wave(53.0 + 9.0 * s as f64)),
                    large: 5e3 * (1.5 + wave(67.0)),
                    small: 1e3,
                    count: 40.0,
                });
                Minute {
                    ts: i as i64 * MINUTE_SECS,
                    close: mid,
                    book,
                    trade,
                }
            })
            .collect()
    }

    #[test]
    fn configured_book_is_complete_and_every_feature_resolves() {
        let book = FactorBook::parse(BOOK).unwrap();
        let counts: Vec<_> = book.symbols.values().map(|s| s.count).collect();
        assert_eq!(counts.iter().sum::<usize>(), 117);
        let minutes = synthetic(35);
        for (name, rules) in book.symbols {
            let points = factor_points(&name, &minutes, &rules.factors).unwrap();
            for r in rules.factors {
                let p = &points[&point_id(&name, r.frequency.interval(), &r.name)];
                assert!(p.ready(), "{name} {} has no score", r.name);
                assert!(p.fields["value"].raw.is_some());
            }
        }
    }

    #[test]
    fn s41_resolves_each_rule_before_sign_and_shares_only_raw_calculation() {
        let book = FactorBook::parse(include_str!(
            "../../../config/cta_perp/s41_symbol_deploy.json"
        ))
        .unwrap();
        assert_eq!(book.symbols.len(), 18);
        assert_eq!(book.symbols.values().map(|r| r.count).sum::<usize>(), 220);
        let minutes = synthetic(34);
        for (name, rules) in book.symbols {
            let actual = factor_points(&name, &minutes, &rules.factors).unwrap();
            for r in &rules.factors {
                let p = &actual[&point_id(&name, r.frequency.interval(), &r.name)];
                assert!(p.ready(), "{name} {} has no score", r.name);
                assert_eq!(p.ts_ms, 34 * DAY_SECS * 1000);
                for other in rules.factors.iter().filter(|b| {
                    b.feature == r.feature && b.frequency == r.frequency && b.name != r.name
                }) {
                    let q = &actual[&point_id(&name, r.frequency.interval(), &other.name)];
                    assert_ne!(p.factor_id, q.factor_id);
                    assert_eq!(p.fields, q.fields);
                }
            }
        }
    }

    #[test]
    fn rank_matches_original_transform_and_incomplete_bars_are_excluded() {
        let book = FactorBook::parse(BOOK).unwrap();
        let mut rule = book.symbols["BTCUSDT"].factors[0].clone();
        let w = rule.frequency.minutes();
        let i = rule.frequency.interval();
        let minutes = synthetic(35);
        let bars = fold(&minutes, w);
        let series = Features::new(&bars, w).series(&rule.feature).unwrap();
        let mut normalizer = Transform::new(&Parameters::for_interval(i, false), i);
        let mut expected = Field::default();
        for &raw in &series {
            expected = normalizer.observe(raw.is_finite().then_some(raw), true);
        }
        let id = point_id("BTCUSDT", i, &rule.name);
        let run = |rows: &[Minute], r: &FactorRule| {
            factor_points("BTCUSDT", rows, std::slice::from_ref(r)).unwrap()[&id].clone()
        };
        let point = run(&minutes, &rule);
        assert_eq!(expected, point.fields["value"]);
        rule.sign = -rule.sign;
        assert_eq!(run(&minutes, &rule), point);
        assert_eq!(
            run(&minutes[..minutes.len() - 1], &rule),
            run(&minutes[..minutes.len() - w], &rule)
        );
    }

    #[test]
    fn gaps_and_unaligned_history_are_rejected() {
        let rules = &FactorBook::parse(BOOK).unwrap().symbols["SOLUSDT"].factors;
        let mut minutes = synthetic(1);
        assert!(factor_points("SOLUSDT", &minutes[1..], rules).is_err());
        minutes.remove(100);
        assert!(factor_points("SOLUSDT", &minutes, rules).is_err());
    }

    #[test]
    fn missing_state_carries_forward_and_missing_flow_is_zero() {
        let minutes = synthetic(1);
        let (previous, mut current) = (minutes[0], minutes[1]);
        current.close = f64::NAN;
        current.book[0].bps_to[1] = f64::NAN;
        current.book[1].outer[OUTER_LEVELS - 1].0 = f64::NAN;
        current.book[0].add = f64::NAN;
        current.trade[1].large = f64::NAN;
        current.fill_missing(Some(&previous));
        assert_eq!(current.close, previous.close);
        assert_eq!(current.book[0].bps_to[1], previous.book[0].bps_to[1]);
        assert_eq!(current.book[1].outer[14].0, previous.book[1].outer[14].0);
        assert_eq!((current.book[0].add, current.trade[1].large), (0.0, 0.0));
    }
}
