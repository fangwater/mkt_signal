use super::*;
use crate::cta_us_stocks::engine::PositionRow;

const AAPL: &str = "AAPL.STK.SMART.USD";
const MSFT: &str = "MSFT.STK.SMART.USD";
const FROM: i64 = 60 * MINUTE_US;

fn target(bar: i64, qty: i64, ready: bool) -> PositionSnapshot {
    PositionSnapshot {
        strategy_name: "us-stocks-01".into(),
        bar_end_us: bar,
        published_us: bar + 1_000_000,
        ready,
        rows: vec![PositionRow {
            instrument: AAPL.into(),
            target_shares: Some(qty),
            decision_us: Some(bar),
            ready,
        }],
    }
}

fn candle(id: &str, bar_end_us: i64, open: f64, close: f64) -> Candle {
    Candle {
        instrument: id.into(),
        bar_end_us,
        open,
        high: open.max(close),
        low: open.min(close),
        close,
        volume: None,
    }
}

fn window() -> NavWindow {
    NavWindow {
        from_us: FROM,
        to_us: FROM + 5 * MINUTE_US,
        initial_equity: 1000.0,
        fee_bps: 10.0,
    }
}

#[test]
fn markers_distinguish_reversal_close_and_carried_positions() {
    let history = Positions {
        opening: BTreeMap::from([(AAPL.into(), 1)]),
        snapshots: vec![
            target(FROM + MINUTE_US, -1, true),
            target(FROM + 2 * MINUTE_US, -1, false),
            target(FROM + 3 * MINUTE_US, 0, true),
        ],
    };
    let signals = changes(&history, &[AAPL.into()]).unwrap();
    assert_eq!(
        signals[AAPL]
            .iter()
            .map(|signal| signal.delta_shares)
            .collect::<Vec<_>>(),
        vec![-2, 1]
    );
    assert_eq!(signals[AAPL][0].bar_end_us, FROM + MINUTE_US);
    assert_eq!(signals[AAPL][0].eligible_open(), FROM + 2 * MINUTE_US);
}

#[test]
fn nav_uses_first_complete_open_then_marks_signed_holdings_at_close() {
    let history = Positions {
        opening: BTreeMap::from([(AAPL.into(), 2)]),
        snapshots: vec![target(FROM + MINUTE_US, -1, true)],
    };
    let marks = BTreeMap::from([(AAPL.into(), 100.0)]);
    let bars = [
        candle(AAPL, FROM + MINUTE_US, 101.0, 102.0),
        candle(AAPL, FROM + 2 * MINUTE_US, 102.0, 106.0),
        candle(AAPL, FROM + 3 * MINUTE_US, 108.0, 107.0),
    ];
    let nav = replay(&history, &[AAPL.into()], &bars, &marks, window()).unwrap();
    assert_eq!(nav.execution_count, 1);
    assert!(nav.pending_instruments.is_empty());
    assert_eq!(nav.points[0].nav_usd, Some(1000.0));
    assert_eq!(nav.points[1].nav_usd, Some(1004.0));
    assert_eq!(nav.points[2].nav_usd, Some(1012.0));
    assert!((nav.points[3].nav_usd.unwrap() - 1016.676).abs() < 1e-8);
    assert!((nav.points[3].fees_usd - 0.324).abs() < 1e-8);
}

#[test]
fn missing_prices_create_gaps_instead_of_zero_marks() {
    let history = Positions {
        opening: BTreeMap::from([(AAPL.into(), 2)]),
        snapshots: vec![target(FROM + MINUTE_US, 0, true)],
    };
    let bars = [candle(MSFT, FROM + MINUTE_US, 300.0, 301.0)];
    let universe = [AAPL.into(), MSFT.into()];
    let missing_anchor = replay(&history, &universe, &bars, &BTreeMap::new(), window()).unwrap();
    assert!(missing_anchor.points.is_empty());
    assert_eq!(missing_anchor.missing_open_marks, [AAPL]);
    let marks = BTreeMap::from([(AAPL.into(), 100.0)]);
    let result = replay(&history, &universe, &bars, &marks, window()).unwrap();
    assert_eq!(result.points[1].nav_usd, None);
    assert_eq!(result.points[1].missing_marks, [AAPL]);
    assert_eq!(result.pending_instruments, [AAPL]);
}
