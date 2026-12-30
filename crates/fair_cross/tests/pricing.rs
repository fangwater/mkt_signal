mod common;
use common::*;
use fair_cross::{cross_section::UsMarket, *};
use serde_json::json;

#[test]
fn date_peer_fixture_and_column_checks() {
    let good = prior();
    let check = |p: &Prior, replay| {
        Pricing::new(
            Setup {
                day: DAY,
                asset: "A",
                instrument: "AUSDT",
                peers: &good.peers,
                asset_id: 0,
                gate: true,
                bitget: false,
                spot_scale: None,
                replay,
            },
            Some(p),
            None,
        )
    };
    assert!(check(&good, false).is_err());
    let mut p = prior();
    p.historical_fixture = false;
    assert!(check(&p, false).is_ok());
    p.columns.swap(0, 1);
    assert!(check(&p, true).is_err());
    let mut p = prior();
    p.peers.insert("B".into(), -1);
    assert!(check(&p, true).is_err());
    let mut p = prior();
    p.history[4] = DAY.into();
    assert!(check(&p, true).is_err());
    let mut p = prior();
    p.gram[0][0] = -1.;
    assert!(check(&p, true).is_err());
    for bad in [f32::NAN, 13., -15.] {
        assert!(Inputs::checked(&[bad; 14]).is_none());
    }
}
#[test]
fn predicts_before_learning_and_requires_strict_watermark() {
    let mut p = pricing();
    let mut tick = |offset, mid| {
        let t = time() + offset;
        p.binance(t, book(t, mid), Ok(inputs(1.)), None).unwrap()
    };
    let a = tick(0, 100.);
    assert!((a.fair_price_100ms.unwrap().online_bp - 1.).abs() < 1e-10);
    assert!((a.fair_price_16ms.unwrap().online_bp + 1.).abs() < 1e-10);
    assert_eq!(a.baseline.unwrap().micro_trend_bp, 2.);
    assert_eq!(a.baseline.unwrap().cross_section_bp, 1.);
    assert_eq!(
        tick(100_000, 100.01).fair_price_100ms.unwrap().labels_used,
        0
    );
    assert_eq!(tick(101_000, 105.).fair_price_100ms.unwrap().labels_used, 0);
    assert_eq!(tick(102_000, 105.).fair_price_100ms.unwrap().labels_used, 1);
    let (counts, s) = p.stats().fair_price_100ms.unwrap();
    assert_eq!((counts.closed, s.n), (1, 1));
    assert!(s.online.sse < 1e-7);
    p.expire(time() + 2_300_000);
    let c = p.stats().fair_price_100ms.unwrap().0;
    assert_eq!((c.expired, c.pending), (3, 0));
}
#[test]
fn visible_replacement_updates_only_future_endpoints_and_keeps_basis() {
    let mut p = pricing();
    let t = time();
    assert!(!p.revise_binance(t, book(t, 100.)));
    p.binance(t, book(t, 100.), Ok(inputs(1.)), None).unwrap();
    let u = t + 100_000;
    let initial = p.binance(u, book(u, 102.), Ok(inputs(1.)), None).unwrap();
    assert!(!p.revise_binance(u + 2_000, book(u - 1_000, 100.)));
    assert!(!p.revise_binance(u + 2_000, book(u, f64::NAN)));
    assert!(p.revise_binance(u + 2_000, book(u, 100.01)));
    assert_eq!(initial.bn.mid(), 102.);
    let (before, _) = p.stats().fair_price_100ms.unwrap();
    assert_eq!((before.started, before.pending, before.closed), (2, 2, 0));
    let v = u + 3_000;
    p.binance(v, book(v, 103.), Ok(inputs(1.)), None).unwrap();
    let (after, scores) = p.stats().fair_price_100ms.unwrap();
    assert_eq!((after.started, after.closed, after.discarded), (3, 1, 0));
    assert!(scores.online.sse < 1e-7);
    assert!(!p.revise_binance(v + MAX_AGE + 1, book(v, 103.)));
    let mut p = pricing();
    for i in 0..=11 {
        let t = time() + i * 1_000_000;
        assert!(p.quote(Venue::Gate, t, book(t, 100.02)));
        let r = p.binance(t, book(t, 100.), Ok(inputs(1.)), None).unwrap();
        assert_eq!(r.gate.unwrap().basis_bp.is_some(), i >= 10);
        if i == 11 {
            assert!(r.fair_price_100ms.unwrap().labels_used > 0);
        }
        assert!(p.revise_binance(t + 2_000, book(t, 100.01)));
    }
    p.reset();
    let t = time() + 12_000_000;
    assert!(p.quote(Venue::Gate, t, book(t, 100.02)));
    let r = p.binance(t, book(t, 100.), Ok(inputs(1.)), None).unwrap();
    assert_eq!(r.gate.unwrap().status, "insufficient_bars");
    assert_eq!(r.fair_price_100ms.unwrap().labels_used, 0);
}

#[test]
fn optional_spot_does_not_change_anchor_and_reset_is_local() {
    let mut p = pricing();
    let t = time();
    assert!(p.quote(Venue::Spot, t, book(t, 50.01)));
    let a = p.binance(t, book(t, 100.), Ok(inputs(0.)), None).unwrap();
    assert!((a.spot.unwrap().residual_bp.unwrap() - 2.).abs() < 1e-8);
    assert_eq!(a.fair_price_100ms.unwrap().fair, 100.);
    let t = t + 600_000;
    let b = p.binance(t, book(t, 100.), Ok(inputs(0.)), None).unwrap();
    assert_eq!(b.spot.unwrap().status, "stale_or_skew");
    assert_eq!(b.fair_price_100ms.unwrap().fair, 100.);
    p.reset_leg(Venue::Gate);
    assert!(p.stats().fair_price_100ms.unwrap().0.pending > 0);
    p.reset();
    assert_eq!(p.stats().fair_price_100ms.unwrap().0.pending, 0);
    let c = p
        .binance(t + 1000, book(t + 1000, 100.), Ok(inputs(1.)), None)
        .unwrap();
    assert_eq!(c.fair_price_100ms.unwrap().labels_used, 0);
    assert_eq!(c.spot.unwrap().status, "missing_spot");
}
#[test]
fn two_venues_one_anchor_and_separate_transmission_labels() {
    let mut p = pricing();
    for i in 0..720 {
        let t = time() + i * 50_000;
        assert!(p.quote(Venue::Gate, t, book(t, 100.02 + (i % 7) as f64 * 0.01)));
        assert!(p.quote(Venue::Bitget, t, book(t, 99.99 - (i % 5) as f64 * 0.01)));
        let row = p
            .binance(
                t,
                book(t, 100. + ((i % 11) - 5) as f64 * 0.02),
                Ok(inputs((i % 11) as f32 / 10.)),
                None,
            )
            .unwrap();
        if i == 210 {
            assert!(row.gate.unwrap().basis_bp.unwrap() > 0.);
            assert!(row.bitget.unwrap().basis_bp.unwrap() < 0.);
        }
        if i == 719 {
            for leg in [row.gate.unwrap(), row.bitget.unwrap()] {
                let forecast = leg.transmission.unwrap()[4].unwrap();
                assert!(forecast.effective_n >= 256.);
                assert!(forecast.bid.is_some() && forecast.ask.is_some());
                let expected = row.bn.mid()
                    * (1.
                        + 1e-4 * (row.fair_price_100ms.unwrap().online_bp + leg.basis_bp.unwrap()));
                assert_eq!(leg.fair_price.unwrap(), expected);
            }
        }
    }
    let before = p.stats().bitget.unwrap()[4].counts.closed;
    assert!(p.quote(
        Venue::Gate,
        time() + 36_500_000,
        book(time() + 36_500_000, 100.)
    ));
    assert_eq!(p.stats().bitget.unwrap()[4].counts.closed, before);
    assert!(p.stats().gate.unwrap()[4].counts.closed > before);
    p.reset_leg(Venue::Gate);
    assert_eq!(p.stats().gate.unwrap()[4].counts.pending, 0);
    assert!(p.stats().bitget.unwrap()[4].counts.pending > 0);
}
#[test]
fn local_confirmation_requires_both_ends_and_tracks_the_visible_clock() {
    let mut p = pricing();
    p.enable_discovery(Some(time()), None).unwrap();
    let mut us = market();
    let t = time() + 10_000_000;
    let then = t - 100_000;
    us.quote("A", then - 1, Some(book(then - 1, 100.)));
    p.quote(Venue::Gate, then, book(then, 100.));
    let start = p
        .binance(then, book(then, 100.), Ok(inputs(0.)), Some(&us))
        .unwrap();
    assert!(start.discovery.unwrap().us_move_bp.is_none());
    us.quote("A", t - 1, Some(book(t - 1, 100.01)));
    us.quote("A", t, None);
    p.quote(Venue::Gate, t, book(t, 99.99));
    let at = p
        .binance(t, book(t, 100.), Ok(inputs(0.)), Some(&us))
        .unwrap()
        .discovery
        .unwrap();
    assert!((at.us_move_bp.unwrap() - 1.).abs() < 0.001);
    assert!((at.pairs[1].unwrap().venue_move_bp.unwrap() + 1.).abs() < 0.001);
    p.reset_leg(Venue::Gate);
    p.quote(Venue::Gate, t + 1, book(t + 1, 99.99));
    let next = p.reprice(t + 1, Some(&us)).unwrap().discovery.unwrap();
    assert!(next.us_move_bp.is_none() && next.pairs[1].unwrap().venue_move_bp.is_none());
}

#[test]
fn us_signed_once_strict_prior_and_missing_members() {
    let mut p = pricing();
    let mut us = market();
    for i in 0..10 {
        let t = time() + i * 1_000_000;
        p.quote(Venue::Gate, t, book(t, 100.02));
        p.binance(t, book(t, 100.), Ok(inputs(0.)), Some(&us))
            .unwrap();
    }
    let t = time() + 10_000_000;
    for (ago, mid) in [(501_000, 99.5), (101_000, 99.9), (1, 100.)] {
        us.quote("B", t - ago, Some(book(t - ago, mid)));
    }
    us.quote("B", t, None);
    p.quote(Venue::Gate, t, book(t, 100.02));
    let row = p
        .binance(t, book(t, 100.), Ok(inputs(0.)), Some(&us))
        .unwrap();
    let f = row.us.unwrap();
    assert_eq!(f.us_basket_coverage, 0.5);
    assert_eq!(f.us_basket_move_500ms, -12.5);
    assert_eq!(f.us_basket_imbalance, -0.25);
    assert!((f.us_basket_move_100ms + 5000. * (100_f64 / 99.9).ln()).abs() < 1e-9);
    let g = row.gate.unwrap();
    let (buy, sell) = (g.us_buy.unwrap(), g.us_sell.unwrap());
    assert_eq!(buy.us_adjustment_bp, -0.25);
    assert_eq!(sell.us_adjustment_bp, 0.25);
    assert_eq!(buy.fair, sell.fair);
    assert!((buy.fair - g.baseline_fair.unwrap() + 0.0025).abs() < 1e-10);
    let next = p
        .binance(t + 1000, book(t + 1000, 100.), Ok(inputs(0.)), Some(&us))
        .unwrap();
    let v = next.gate.unwrap();
    assert_eq!(v.us_buy.unwrap().status, "no_cross_quote");
    assert_eq!(v.baseline_fair.unwrap(), v.us_sell.unwrap().fair);
}
#[test]
fn satellite_reprice_expires_sip_with_the_binance_book() {
    let mut p = pricing();
    let mut us = market();
    let t = time() + 10_000_000;
    for i in 0..=10 {
        let now = time() + i * 1_000_000;
        assert!(p.quote(Venue::Gate, now, book(now, 100.02)));
        p.binance(now, book(now, 100.), Ok(inputs(0.)), Some(&us))
            .unwrap();
    }
    // 新到的 SIP 和 Gate 不能刷新 Binance 的原始撮合时间。
    let end = t + MAX_AGE;
    us.quote("B", end - 1, Some(book(end - 1, 99.)));
    assert!(p.quote(Venue::Gate, end, book(end, 100.01)));
    let valid = p.reprice(end, Some(&us)).unwrap();
    assert_eq!(valid.gate.unwrap().us_buy.unwrap().status, "active");
    assert!(valid.fair_price_100ms.is_none());
    assert!(p.quote(Venue::Gate, end + 1, book(end + 1, 100.03)));
    let expired = p.reprice(end + 1, Some(&us)).unwrap();
    assert_eq!(expired.status, "stale_bn");
    assert!(expired.baseline.is_none());
    let g = expired.gate.unwrap();
    assert!(g.basis_bp.is_some() && g.baseline_fair.is_none());
    assert!(g.us_buy.is_none() && g.us_sell.is_none());
    assert!(g.fair_price.is_none() && g.decision_fair.is_none());
    let fresh = p
        .binance(end + 2, book(end + 2, 100.), Ok(inputs(0.)), Some(&us))
        .unwrap();
    assert_eq!(fresh.gate.unwrap().us_sell.unwrap().status, "active");
}

#[test]
fn invalid_us_release_cannot_be_scored() {
    let load = |r| {
        UsMarket::load(
            DAY,
            &["A".into()],
            serde_json::from_value(r).unwrap(),
            serde_json::from_value(json!({"ric":{},"routes":{}})).unwrap(),
        )
    };
    let mut r = release();
    r["trained_through"] = json!(DAY);
    assert!(load(r).is_err());
    let mut r = release();
    r["models"]["500"]["q"]["sd"][1] = json!(0);
    assert!(load(r).is_err());
    let mut r = release();
    r["roster"][0]["ms"] = json!(1000);
    assert!(load(r).is_err());
}

#[test]
fn us_low_low_uses_separate_one_second_pair_and_resets_independently() {
    let mut r = release();
    let row = &mut r["roster"][0];
    row["liquidity"] = json!("LOW");
    row["transmission"] = json!("LOW");
    row["ms"] = json!(1000);
    r["models"]["1000"]["q"]["beta"][0] = json!(3.);
    let map = json!({"ric":{"B":"B.O"},"routes":{"A":{"self":[],"peer":[["B",1]],"index":[]}}});
    let mut us = UsMarket::load(
        DAY,
        &["A".into()],
        serde_json::from_value(r).unwrap(),
        serde_json::from_value(map).unwrap(),
    )
    .unwrap();
    let mut p = pricing();
    for i in 0..=11 {
        let t = time() + i * 1_000_000;
        if i == 10 {
            us.quote("B", t - 1, Some(book(t - 10, 100.)));
        }
        if i == 11 {
            us.reset();
        }
        p.quote(Venue::Gate, t, book(t, 100.02));
        let row = p
            .binance(t, book(t, 100.), Ok(inputs(0.)), Some(&us))
            .unwrap();
        if i >= 10 {
            let g = row.gate.unwrap();
            let a = g.us_buy.unwrap();
            assert_eq!(a.horizon_ms, 1000);
            if i == 10 {
                assert_eq!(a.us_adjustment_bp, 1.5);
            } else {
                assert_eq!(a.status, "no_cross_quote");
                assert_eq!(a.fair, g.baseline_fair.unwrap());
            }
        }
    }
}

#[test]
fn decision_reference_learns_only_mature_residuals_and_separates_input_masks() {
    let mut p = pricing();
    let mut us = market();
    let mut calibrated = 0;
    let mut both = 0;
    let mut last = 0;
    for i in 0..1_101 {
        let t = time() + i * 50_000;
        let mid = 100. + ((i % 12) as f64 - 6.) * 0.003;
        us.quote("B", t - 1, Some(book(t - 1, 100.)));
        us.quote("QQQ", t - 1, Some(book(t - 1, 300.)));
        us.quote("A", t - 1, Some(book(t - 1, 100.)));
        assert!(p.quote(Venue::Gate, t, book(t, 100.02)));
        if i < 1050 {
            assert!(p.quote(Venue::Spot, t, book(t, 50.008)));
        }
        let x = inputs(0.3);
        let price = p.binance(t, book(t, mid), Ok(x), Some(&us)).unwrap();
        let leg = price.gate.unwrap();
        let Some([buy, sell]) = leg.decision_fair else {
            continue;
        };
        let sum = p
            .contributions(x)
            .unwrap()
            .iter()
            .sum::<f64>()
            .clamp(-10., 10.);
        assert_eq!(sum, price.fair_price_100ms.unwrap().online_bp);
        if i > 1060 {
            assert_eq!(buy.sources, 2);
            assert!(buy.weights.is_none());
            assert_eq!(buy.fair, leg.fair_price.unwrap());
        } else if buy.sources == 3 {
            both += 1;
            assert_eq!(buy.labels, sell.labels);
            if buy.labels < 256 {
                assert!(buy.weights.is_none());
                assert_eq!(buy.fair, leg.fair_price.unwrap());
            } else {
                assert!(buy.weights.is_some());
                if buy.spot_bp.abs() > 1e-6 && buy.us_bp.abs() > 1e-6 {
                    calibrated += 1;
                }
                assert!(
                    (buy.fair - leg.fair_price.unwrap() - mid * (buy.spot_bp + buy.us_bp) * 1e-4)
                        .abs()
                        < 1e-12
                );
                assert!((buy.fair - sell.fair).abs() < 1e-10);
            }
            last = buy.labels;
        }
    }
    assert!(
        calibrated > 100 && both > 700 && last >= 400,
        "{calibrated} {both} {last}"
    );
}

#[test]
fn shadow_cold_start_needs_confirmed_labels_and_never_backdates() {
    let mut p = IntradayShadow::new(DAY).unwrap();
    let mut first = [None, None];
    for i in 0..400 {
        let t = time() + i * 1000;
        let out = p
            .update(t, book(t, 100. + i as f64 * 0.001), Some(inputs(1.)))
            .unwrap();
        for (k, pred) in out.into_iter().enumerate() {
            if let Some(d) = pred {
                assert!(d.labels_used >= 256);
                assert!(d.fair.is_finite());
                first[k].get_or_insert(i);
                if k == 0 {
                    assert!(
                        (p.terms(inputs(1.)).iter().sum::<f64>().clamp(-10., 10.) - d.online_bp)
                            .abs()
                            < 1e-8
                    );
                }
            }
        }
    }
    // 第 0 个样本在 101 ms 才结算，第 255 个在 356 ms，357 ms 开始使用。
    assert_eq!(first, [Some(357), Some(273)]);
    assert!(p
        .update(time() + 500_000, book(time() + 399_000, 100.), None)
        .is_err());
    assert!(p
        .update(time() + DAY_US, book(time() + DAY_US, 100.), None)
        .is_err());
}

#[test]
fn online_matches_intraday_and_treats_a_reset_as_a_new_warmup() {
    let p = prior();
    let setup = || Setup {
        day: DAY,
        asset: "A",
        instrument: "AUSDT",
        peers: &p.peers,
        asset_id: 0,
        gate: true,
        bitget: false,
        spot_scale: None,
        replay: false,
    };
    let mut no_prior = Pricing::new(setup(), None, None).unwrap();
    let mut live = Pricing::online(setup()).unwrap();
    assert_eq!(live.basis_min_periods(), 12);
    for n in [0, 16] {
        assert!(Pricing::online_with_basis_min_periods(setup(), n).is_err());
    }
    let mut quick = Pricing::online_with_basis_min_periods(setup(), 1).unwrap();
    quick.reset();
    assert_eq!(quick.basis_min_periods(), 1);
    let mut reference = IntradayShadow::new(DAY).unwrap();
    assert!(live.is_online() && !no_prior.is_online());
    let x = inputs(0.8);
    for i in 0..500 {
        let t = time() + i * 1000;
        let q = book(t, 100. + (i % 31) as f64 * 0.001);
        let v = live.binance(t, q, Ok(x), None).unwrap();
        let early = quick.binance(t, q, Ok(x), None).unwrap();
        assert_eq!(v.status, early.status);
        assert_eq!(
            v.fair_price_100ms.map(|z| z.fair),
            early.fair_price_100ms.map(|z| z.fair)
        );
        let u = no_prior.binance(t, q, Ok(x), None).unwrap();
        assert_eq!(u.status, "missing_prior");
        assert!(u.fair_price_100ms.is_none() && u.fair_price_16ms.is_none());
        assert_eq!(v.status, if i < 357 { "online_warmup" } else { "ok" });
        let [a, b] = reference.update(t, q, Some(x)).unwrap();
        assert_eq!(v.fair_price_100ms.map(|p| p.fair), a.map(|p| p.fair));
        assert_eq!(v.fair_price_16ms.map(|p| p.fair), b.map(|p| p.fair));
        if a.is_some() {
            assert_eq!(live.contributions(x), Some(reference.terms(x)));
        }
    }
    let scores = live.stats();
    assert_eq!(scores.fair_price_100ms.unwrap().1.n, 42);
    assert_eq!(scores.fair_price_16ms.unwrap().1.n, 210);
    live.reset();
    let t = time() + 500_000;
    let p = live.binance(t, book(t, 101.), Ok(x), None).unwrap();
    assert_eq!(p.status, "online_warmup");
    assert!(p.fair_price_100ms.is_none() && p.fair_price_16ms.is_none());
    assert_eq!(live.coefficients(), Some([0.; 14]));
}

#[test]
fn instant_quotes_preserve_one_last_training_origin_and_causal_labels() {
    let mut p = pricing();
    let t = time();
    let initial = p.binance(t, book(t, 100.), Ok(inputs(1.)), None).unwrap();
    let changed = p
        .binance(t + 400, book(t, 101.), Ok(inputs(0.)), None)
        .unwrap();
    assert_eq!(initial.decision_us, t);
    assert_eq!(changed.decision_us, t + 400);
    assert_eq!(changed.fair_price_100ms.unwrap().fair, 101.);
    assert_ne!(
        initial.fair_price_100ms.unwrap().fair,
        changed.fair_price_100ms.unwrap().fair
    );
    for i in 1..=5 {
        let now = t + 400 + i * 10;
        assert!(p.quote(Venue::Gate, now, book(now, 100. + i as f64)));
        let r = p.reprice(now, None).unwrap();
        assert_eq!(r.decision_us, now);
        assert_eq!(r.bn.source_us, t);
        assert_eq!(r.gate.unwrap().quote.unwrap().source_us, now);
        assert!(r.gate.unwrap().transmission.is_none());
        assert_eq!(r.fair_price_100ms.unwrap().fair, 101.);
    }
    let n = p.stats().fair_price_100ms.unwrap().0;
    assert_eq!((n.started, n.pending, n.closed), (1, 1, 0));
    let guard = p.reprice(t + 16_400, None).unwrap();
    assert!(guard.fair_price_16ms.is_none() && guard.fair_price_100ms.is_some());
    assert_eq!(
        p.reprice(t + 100_400, None).unwrap().status,
        "expired_prediction"
    );
    let u = t + 100_000;
    p.binance(u + 900, book(u, 101.), Ok(inputs(1.)), None)
        .unwrap();
    assert_eq!(p.stats().fair_price_100ms.unwrap().0.closed, 0);
    p.binance(u + 2000, book(u + 1000, 120.), Ok(inputs(1.)), None)
        .unwrap();
    let (n, s) = p.stats().fair_price_100ms.unwrap();
    assert_eq!((n.started, n.closed, s.n), (3, 1, 1));
    assert_eq!(s.online.sse, 0.);
    p.reset();
    assert!(p.reprice(u + 3000, None).is_none());
}

#[test]
fn gate_discovery_does_not_need_bitget_or_external_calibration() {
    let a = prior();
    let mut p = Pricing::new(
        Setup {
            day: DAY,
            asset: "A",
            instrument: "AUSDT",
            peers: &a.peers,
            asset_id: 0,
            gate: true,
            bitget: false,
            spot_scale: None,
            replay: true,
        },
        Some(&a),
        None,
    )
    .unwrap();
    assert!(p.enable_discovery(Some(i64::MIN), None).is_err());
    p.enable_discovery(None, None).unwrap();
    assert!(!p.bitget_micro_enabled());
    assert!(p.enable_discovery(None, None).is_err());
    let t = time();
    assert!(p.quote(Venue::Gate, t, book(t, 100.02)));
    let s = p
        .binance(t, book(t, 100.), Ok(inputs(0.)), None)
        .unwrap()
        .discovery
        .unwrap();
    assert!(s.pairs[0].is_none() && s.bitget_100ms_bp.is_none());
    assert!(s.pairs[1].is_some() && s.pairs[1].unwrap().minute.bn_closer.is_none());
    assert!(s.signals(t).iter().all(Option::is_none));
    assert!(
        !p.discovery_stats().unwrap().pairs[1]
            .as_ref()
            .unwrap()
            .calibrated
    );
}

#[test]
#[ignore = "release pricing cost, batch means only"]
fn discovery_cost() {
    use std::{hint::black_box, time::Instant};
    // Identical warmed input. One round contains one BBO per venue, two public trades and
    // three immediate evaluations. Excludes IPC, feature publisher, JSON and order submission.
    const BATCH: i64 = 128;
    for on in [false, true] {
        let mut p = pricing();
        let start = time();
        if on {
            p.enable_discovery(Some(start), None).unwrap();
        }
        if on {
            p.enable_shared(true).unwrap();
        }
        let mut times = [0.; 201];
        for n in -32..201 {
            let begin = Instant::now();
            for i in 0..BATCH {
                let j = (n + 32) * BATCH + i;
                let t = start + j * 2000;
                let m = 100. + (j % 10) as f64 * 0.001;
                p.public_trade(None, t, t, 1, m, 1.);
                black_box(p.binance(t, book(t, m), Ok(inputs((j % 10) as f32 * 0.1)), None));
                p.public_trade(Some(Venue::Bitget), t + 1, t, -1, m, 1.);
                p.quote_local(Venue::Bitget, t + 2, book(t, m - 0.01), Some([0.1; 12]));
                black_box(p.reprice(t + 2, None));
                p.quote(Venue::Gate, t + 3, book(t, m + 0.01));
                black_box(p.reprice(t + 3, None));
            }
            if n >= 0 {
                times[n as usize] = begin.elapsed().as_nanos() as f64 / BATCH as f64;
            }
        }
        times.sort_unstable_by(f64::total_cmp);
        if on {
            assert!(p.discovery_stats().unwrap().pairs[0].as_ref().unwrap().rx[0].score[0].n > 256);
        }
        println!(
            "discovery={on}, batch {BATCH}, per round p50 {:.0} ns p99 {:.0} ns",
            times[100], times[198]
        );
    }
}

#[test]
fn all_five_price_sources_move_the_same_center_and_cannot_replace_rx() {
    let mut p = pricing();
    p.enable_discovery(Some(time()), None).unwrap();
    p.enable_shared(true).unwrap();
    // Bybit 不读回放预置表。逐分钟用实际接口建立与三条预置腿相同的历史。
    for i in (0..12).rev() {
        let t = time() - i * 60_000_000 - 1_000;
        assert!(p.bybit_trade(t, t, 100., 2.));
        p.binance(t, book(t, 100.), Ok(inputs(0.)), None).unwrap();
    }
    let mut row = None;
    for i in 0..=12 {
        let now = time() + 600_000 + i * 1_000_000;
        assert!(p.quote(Venue::Bitget, now, book(now, 99.99)));
        assert!(p.quote(Venue::Gate, now, book(now, 100.02)));
        assert!(p.quote(Venue::Spot, now, book(now, 50.)));
        assert!(p.bybit_quote(now, book(now, 100.)));
        row = p.binance(now, book(now, 100.), Ok(inputs(0.)), None);
    }
    let before = row.unwrap();
    let shared = before.shared.unwrap();
    assert!(shared.weights.iter().all(|w| *w > 0.), "{shared:?}");
    assert!((shared.weights.iter().sum::<f64>() - 1.).abs() < 1e-12);
    assert!((shared.center - 100.).abs() < 1e-9);
    assert!(before.gate.unwrap().decision_fair.is_none());
    let now = before.decision_us + 1;
    assert!(p.bybit_quote(now, book(now, 100.04)));
    let after = p.reprice(now, None).unwrap();
    let s = after.shared.unwrap();
    assert!(s.center > shared.center);
    let fair = 100. * (s.weights[4] * 1.0004_f64.ln()).exp();
    assert!((s.fair - fair).abs() < 1e-9);
    for l in [after.gate.unwrap(), after.bitget.unwrap()] {
        assert!((l.fair_price.unwrap() - s.fair - l.basis_bp.unwrap() * 0.01).abs() < 1e-9);
    }
    assert_eq!(before.bn.bid, after.bn.bid);
    assert_eq!(
        before.fair_price_100ms.unwrap().fair,
        after.fair_price_100ms.unwrap().fair
    );
    p.reset_bybit();
    let r = p.reprice(now + 1, None).unwrap().shared.unwrap();
    assert_eq!(r.weights[4], 0.);
    assert!((r.weights.iter().sum::<f64>() - 1.).abs() < 1e-12);
    assert!(p.quote(Venue::Bitget, now + 2, book(now + 2, 99.95)));
    let signed = p.reprice(now + 2, None).unwrap().shared.unwrap();
    assert!(signed.center < 100. && signed.weights[1] > 0.);
    assert!(p.quote(Venue::Gate, now + 3, book(now + 3, 100.08)));
    assert!(p.reprice(now + 3, None).unwrap().shared.unwrap().center > signed.center);
    assert!(p.quote(Venue::Spot, now + 4, book(now + 4, 51.)));
    assert_eq!(
        p.reprice(now + 4, None).unwrap().shared.unwrap().weights[3],
        0.
    );
    let now = now + MAX_AGE + 10;
    let r = p
        .binance(now, book(now, 100.), Ok(inputs(0.)), None)
        .unwrap();
    assert_eq!(r.shared.unwrap().weights, [1., 0., 0., 0., 0.]);
    assert_eq!(r.shared.unwrap().fair, r.fair_price_100ms.unwrap().fair);
}

#[test]
fn shared_learning_uses_only_previous_frames_and_renormalizes() {
    let mut p = pricing();
    p.enable_shared(false).unwrap();
    assert!(!p.has_bybit());
    let t = time();
    let mut tick = |at: i64, bg: f64| {
        assert!(p.quote(Venue::Bitget, at, book(at, bg)));
        assert!(p.quote(Venue::Gate, at, book(at, 100.02)));
        p.binance(at, book(at, 100.), Ok(inputs(0.)), None)
            .unwrap()
            .shared
            .unwrap()
    };
    for i in 0..=10 {
        tick(t + i * 1_000_000, 99.99);
    }
    let at = t + 10_010_000;
    let stable = tick(at, 99.99);
    let shock = tick(at + 10_000, 100.07);
    let edge = tick(at + 110_000, 99.99);
    let confirm = tick(at + 110_001, 99.99);
    let learned = tick(at + 110_002, 99.99);
    assert_eq!(shock.error_bp[1], 0.);
    assert_eq!(edge.error_bp[1], confirm.error_bp[1]);
    assert!(learned.error_bp[1] > confirm.error_bp[1]);
    assert!(learned.weights[1] < stable.weights[1]);
    assert!(p.shared_stats().unwrap().comparison.n > 0);
}
