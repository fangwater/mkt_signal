use fair_cross::Top;
fn book(source_us: i64, mid: f64) -> Top {
    Top {
        source_us,
        bid: mid - 0.01,
        ask: mid + 0.01,
        bid_size: 1.,
        ask_size: 1.,
    }
}
use fair_cross::reversion::PairedBasis;

const M: i64 = 60_000_000;
const T: i64 = 30 * M + 500_000;
fn feed(p: &mut PairedBasis, t: i64, price: f64) {
    for i in 0..10 {
        let now = t + i * 1_000_000;
        p.sample(now, Some(book(now, 100.)), Some(book(now, price)));
    }
}
#[test]
fn minute_uses_paired_mids_without_forward_fill_or_future_inputs() {
    let mut p = PairedBasis::default();
    feed(&mut p, T, 100.06);
    assert!(p.sample(T + 59_000_000, None, None).is_none());
    let b = p
        .sample(T + M, Some(book(T + M, 100.)), Some(book(T + M, 150.)))
        .unwrap();
    assert!((b.paired15_bp - 6.).abs() < 1e-8);
    assert_eq!(b.minutes, 1);
    assert!(p.sample(T + M, None, None).is_none());
    assert!(p.sample(T + M - 1_000_000, None, None).is_none());
    assert!((b.recovery_bp(T + M, 12., 8., [0.75, 0.25]).unwrap() - 3.5).abs() < 1e-8);
    assert!(b.recovery_bp(T + M, 12., 8., [1.01, 0.]).is_none());
    assert!(b.recovery_bp(T + 2 * M, 12., 8., [1., 0.]).is_none());
    assert!(p.sample(T + 2 * M, None, None).is_none());
}
#[test]
fn stale_skewed_and_thin_minutes_cannot_anchor() {
    let mut p = PairedBasis::default();
    for i in 0..60 {
        let t = T + i * 1_000_000;
        let lag = if i < 9 { 0 } else { 250_001 };
        p.sample(t, Some(book(t, 100.)), Some(book(t - lag, 101.)));
    }
    assert!(p.sample(T + M, None, None).is_none());
    for i in 1..60 {
        let t = T + M + i * 1_000_000;
        p.sample(
            t,
            Some(book(t - 500_001, 100.)),
            Some(book(t - 500_001, 101.)),
        );
    }
    assert!(p.sample(T + 2 * M, None, None).is_none());
}
#[test]
fn weights_each_minute_once_and_expires_by_clock() {
    let mut p = PairedBasis::default();
    for j in 0..16 {
        feed(&mut p, T + j * M, 100. + j as f64 * 0.01);
    }
    let b = p.sample(T + 16 * M, None, None).unwrap();
    assert_eq!((b.short_minutes, b.minutes), (3, 15));
    assert!((b.paired15_bp - 8.).abs() < 1e-8);
    assert!((b.paired3_bp - 14.).abs() < 1e-8);
    feed(&mut p, T + 32 * M, 99.5);
    let b = p.sample(T + 33 * M, None, None).unwrap();
    assert_eq!((b.short_minutes, b.minutes), (1, 1));
    assert!((b.paired15_bp + 50.).abs() < 1e-8);
}
#[test]
fn paired_fast_requires_its_own_warmup_and_resets_on_a_gap() {
    let mut p = PairedBasis::default();
    feed(&mut p, T, 100.06);
    let mut fast = None;
    for j in 0..=10 {
        let t = T + M + j * 1_000_000;
        let a = Some(book(t, 100.));
        let b = Some(book(t, 100.10));
        let center = p.sample(t, a, b).unwrap();
        assert!((center.paired15_bp - 6.).abs() < 1e-8);
        fast = p.update_fast(t, a, b);
        assert_eq!(fast.is_some(), j == 10);
    }
    assert!((fast.unwrap() - (10. - 4. * (30.0_f64 / 31.).powi(10))).abs() < 1e-8);
    let t = T + M + 12_000_000;
    assert!(p
        .update_fast(t, Some(book(t, 100.)), Some(book(t, 100.10)))
        .is_none());
    assert!(p
        .update_fast(t - 1, Some(book(t, 100.)), Some(book(t, 100.10)))
        .is_none());
    assert!(p.sample(t - 1_000_000, None, None).is_none());
}
