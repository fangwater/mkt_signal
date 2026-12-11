//! Three-day time-series momentum, one vote in the v3 product position.
//!
//! The daily return is the same-contract move of yesterday's busiest contract:
//! each contract's day price is its volume-weighted 1-minute VWAP, and the
//! busiest contract is the one with the most lots that day. The signal on day
//! t is the sign of the three-day compounded return. The position that earns
//! the next session is the mean of the previous five signs. A day whose
//! 20-day average volume is below 10,000 lots, or one of the first 120
//! sessions of a product first listed after the sample start, has no signal.
//!
//! The vote is that mean, in [-1, 1], multiplied by the rule sign. It is one
//! equal-weight factor next to the catalog rules. No signal leaves the vote
//! out, so a thin day does not pull the product average toward zero.
use anyhow::{Context, Result};
use polars::prelude::{DataType, ParquetReader, SerReader};
use std::{collections::HashMap, fs, io::BufReader, path::PathBuf};

const HOLD_DAYS: usize = 5;
const MOMENTUM_DAYS: usize = 3;
const VOLUME_DAYS: usize = 20;
const LOOKBACK_DAYS: usize = 40;
const NEW_LISTING_DAYS: usize = 120;
const MIN_AVERAGE_LOTS: f64 = 10_000.0;
/// A product whose first file is on or before this day is treated as listed
/// before the sample, matching the research mask.
const LISTED_ON_OR_BEFORE: u32 = 20210110;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Key {
    pub trading_day: u32,
    pub complete_day: u32,
    /// Modification time of `complete_day`'s file. A rewritten tape is reread.
    pub mtime_ms: u64,
    pub sign: i8,
}

pub struct Tape {
    pub day: u32,
    pub mtime_ms: u64,
}

struct Day {
    day: u32,
    lots: f64,
    main: String,
    prices: HashMap<String, f64>,
}

fn minute_root() -> PathBuf {
    std::env::var_os("CTA_MINUTE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1min")
        })
}

fn product_dir(symbol: &str) -> Result<PathBuf> {
    let venue = cn_futures_core::segments::exchange_of(symbol)
        .with_context(|| format!("no minute venue for {symbol}"))?;
    Ok(minute_root().join(venue).join(symbol))
}

fn day_stems(dir: &PathBuf) -> Result<Vec<u32>> {
    let mut days = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("read {}", dir.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(stem) = name.strip_suffix(".parquet") else {
            continue;
        };
        if let Ok(day) = stem.parse::<u32>() {
            days.push(day);
        }
    }
    days.sort_unstable();
    days.dedup();
    Ok(days)
}

/// Newest minute file strictly before the session the worker is trading.
pub fn latest_tape(symbol: &str, trading_day: u32) -> Option<Tape> {
    let dir = product_dir(symbol).ok()?;
    let day = day_stems(&dir)
        .ok()?
        .into_iter()
        .rev()
        .find(|day| *day < trading_day)?;
    let modified = fs::metadata(dir.join(format!("{day}.parquet")))
        .ok()?
        .modified()
        .ok()?;
    let mtime_ms = modified
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;
    Some(Tape { day, mtime_ms })
}

fn read_day(path: &PathBuf) -> Result<HashMap<String, (f64, f64)>> {
    let file = fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let frame = ParquetReader::new(BufReader::new(file))
        .with_columns(Some(vec![
            "contract_id".to_owned(),
            "volume".to_owned(),
            "vwap".to_owned(),
        ]))
        .finish()?;
    let names = frame.column("contract_id")?.cast(&DataType::String)?;
    let names = names.str()?;
    let volume = frame.column("volume")?.cast(&DataType::Float64)?;
    let volume = volume.f64()?;
    let vwap = frame.column("vwap")?.cast(&DataType::Float64)?;
    let vwap = vwap.f64()?;
    let mut notion_vol: HashMap<String, (f64, f64)> = HashMap::new();
    for i in 0..names.len() {
        let (Some(name), Some(vol), Some(px)) = (names.get(i), volume.get(i), vwap.get(i)) else {
            continue;
        };
        if vol > 0.0 && px > 0.0 && vol.is_finite() && px.is_finite() {
            let slot = notion_vol.entry(name.to_owned()).or_insert((0.0, 0.0));
            slot.0 += px * vol;
            slot.1 += vol;
        }
    }
    Ok(notion_vol
        .into_iter()
        .filter(|(_, (_, vol))| *vol > 0.0)
        .map(|(name, (notion, vol))| (name, (notion / vol, vol)))
        .collect())
}

fn load_days(dir: &PathBuf, trading_day: u32, all_days: &[u32]) -> Result<Vec<Day>> {
    let chosen: Vec<u32> = all_days
        .iter()
        .copied()
        .filter(|day| *day < trading_day)
        .rev()
        .take(LOOKBACK_DAYS)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let mut days = Vec::with_capacity(chosen.len());
    for day in chosen {
        let contracts = read_day(&dir.join(format!("{day}.parquet")))
            .with_context(|| format!("{day} minute tape"))?;
        if contracts.is_empty() {
            continue;
        }
        let mut lots = 0.0;
        let mut main: Option<(&str, f64)> = None;
        let mut prices = HashMap::with_capacity(contracts.len());
        for (name, (price, vol)) in &contracts {
            lots += vol;
            prices.insert(name.clone(), *price);
            match main {
                Some((_, best)) if *vol <= best => {}
                _ => main = Some((name.as_str(), *vol)),
            }
        }
        let Some((main, _)) = main else { continue };
        days.push(Day {
            day,
            lots,
            main: main.to_owned(),
            prices,
        });
    }
    Ok(days)
}

fn compound(window: &[Option<f64>]) -> Option<f64> {
    let mut sum = 0.0;
    for value in window {
        let value = (*value)?;
        if !value.is_finite() {
            return None;
        }
        sum += value.max(-0.999).ln_1p();
    }
    let compounded = sum.exp_m1();
    compounded.is_finite().then_some(compounded)
}

fn sign_of(value: f64) -> f64 {
    if value > 0.0 {
        1.0
    } else if value < 0.0 {
        -1.0
    } else {
        0.0
    }
}

/// Position for the session after the last row of `holder`.
pub(super) fn position_of(
    holder: &[Option<f64>],
    lots: &[f64],
    ranks: &[usize],
    listed_before: bool,
    sign: i8,
) -> Option<f64> {
    if holder.len() != lots.len() || holder.len() != ranks.len() || !matches!(sign, -1 | 1) {
        return None;
    }
    let mut signal = Vec::with_capacity(holder.len());
    for i in 0..holder.len() {
        let thick = i + 1 >= VOLUME_DAYS
            && lots[i + 1 - VOLUME_DAYS..=i].iter().sum::<f64>() / VOLUME_DAYS as f64
                >= MIN_AVERAGE_LOTS;
        let established = listed_before || ranks[i] > NEW_LISTING_DAYS;
        let value = if i + 1 >= MOMENTUM_DAYS && thick && established {
            compound(&holder[i + 1 - MOMENTUM_DAYS..=i]).map(sign_of)
        } else {
            None
        };
        signal.push(value);
    }
    let tail = signal.get(signal.len().saturating_sub(HOLD_DAYS)..)?;
    if tail.len() < HOLD_DAYS || tail.iter().any(Option::is_none) {
        return None;
    }
    let mean = tail.iter().flatten().sum::<f64>() / HOLD_DAYS as f64;
    mean.is_finite().then_some(mean * f64::from(sign))
}

pub fn position(symbol: &str, key: Key) -> Result<Option<f64>> {
    let dir = product_dir(symbol)?;
    let all_days = day_stems(&dir)?;
    let listed_before = all_days
        .first()
        .is_some_and(|day| *day <= LISTED_ON_OR_BEFORE);
    let days = load_days(&dir, key.trading_day, &all_days)?;
    let mut holder = vec![None; days.len()];
    for i in 1..days.len() {
        let previous = &days[i - 1].main;
        let (Some(&yesterday), Some(&today)) = (
            days[i - 1].prices.get(previous),
            days[i].prices.get(previous),
        ) else {
            continue;
        };
        if yesterday > 0.0 && today > 0.0 {
            holder[i] = Some(today / yesterday - 1.0);
        }
    }
    let lots: Vec<f64> = days.iter().map(|day| day.lots).collect();
    let ranks: Vec<usize> = days
        .iter()
        .map(|day| all_days.partition_point(|listed| *listed <= day.day))
        .collect();
    Ok(position_of(&holder, &lots, &ranks, listed_before, key.sign))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rising(n: usize) -> (Vec<Option<f64>>, Vec<f64>, Vec<usize>) {
        (vec![Some(0.01); n], vec![20_000.0; n], vec![1_000; n])
    }

    #[test]
    fn full_agreement_is_one_lot_of_vote() {
        let (holder, lots, ranks) = rising(24);
        assert_eq!(position_of(&holder, &lots, &ranks, true, 1), Some(1.0));
        assert_eq!(position_of(&holder, &lots, &ranks, true, -1), Some(-1.0));
    }

    #[test]
    fn thin_volume_does_not_vote() {
        let (holder, _, ranks) = rising(24);
        let lots = vec![100.0; 24];
        assert_eq!(position_of(&holder, &lots, &ranks, true, 1), None);
    }

    #[test]
    fn split_signs_keep_the_five_day_mean() {
        let mut holder = vec![Some(0.01); 30];
        // Only the newest three-day window is negative, so four of the five
        // held signs stay long and the newest turns short: mean 0.6.
        holder[29] = Some(-0.50);
        let lots = vec![20_000.0; 30];
        let ranks = vec![1_000; 30];
        let position = position_of(&holder, &lots, &ranks, true, 1).unwrap();
        assert!((position - 0.6).abs() < 1e-9, "{position}");
    }

    #[test]
    fn a_new_listing_stays_flat_for_120_sessions() {
        let (holder, lots, _) = rising(24);
        let ranks: Vec<usize> = (1..=24).collect();
        assert_eq!(position_of(&holder, &lots, &ranks, false, 1), None);
    }

    #[test]
    fn black_votes_for_the_session_of_20261210() {
        if !PathBuf::from(
            "/mnt/hdd-raid5-72t/liang_torch/cn_futures_data/baseline_data_1min/xsge/RB",
        )
        .is_dir()
        {
            return;
        }
        let key = Key {
            trading_day: 20261210,
            complete_day: 20261209,
            mtime_ms: 0,
            sign: 1,
        };
        let expect = [
            ("RB", -0.2),
            ("HC", -0.2),
            ("J", 1.0),
            ("JM", -0.2),
            ("FG", -0.6),
            ("SF", -1.0),
            ("SM", -1.0),
        ];
        for (symbol, want) in expect {
            let got = position(symbol, key).unwrap();
            let Some(got) = got else {
                panic!("{symbol} had no vote");
            };
            assert!((got - want).abs() < 1e-9, "{symbol} {got} != {want}");
        }
    }
}
