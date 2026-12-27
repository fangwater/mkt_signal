use fair_cross::{
    decision::Test,
    sizing::{FeeSnapshot, Plan},
};

#[test]
fn unequal_maker_fees_are_charged_once_and_retain_the_two_notional_bases() {
    let q = Test::with_fees(1, 100.05, 100., 100.02, 100.03, [-0.5, -0.2], 0.4);
    assert!((q.hedge_bp - 3.70006).abs() < 1e-9);
    let amended = q.at_price(1, 100.01);
    assert_eq!((amended.maker_bp, amended.hedge_maker_bp), (-0.5, -0.2));
    assert!((amended.hedge_bp - (200. / 100.01 + 0.5 + 0.2 * 100.03 / 100.01)).abs() < 1e-9);
    let sell = Test::with_fees(-1, 99.95, 100., 99.98, 99.97, [-0.5, -0.2], 0.4);
    assert!((sell.hedge_bp - 3.69994).abs() < 1e-9);
}

#[test]
fn fee_file_is_matched_by_enabled_contract_and_applied_as_a_unit() {
    let mut p: Plan =
        serde_json::from_str(include_str!("../../../scripts/fair_cross/sizing_plan.json")).unwrap();
    let fees: FeeSnapshot = serde_json::from_str(
        r#"{"as_of_utc":"2026-12-27T00:00:00Z","by_symbol":{
      "XAUUSDT":{"gate":{"symbol":"XAU_USDT","maker_fee_bp":-0.5,"taker_fee_bp":0.96},
        "binance_rx":{"symbol":"BINANCE_PERP_XAU_USDT","maker_fee_bp":-0.2,"taker_fee_bp":0.88}}
    }}"#,
    )
    .unwrap();
    assert!(fees.apply(&mut p).is_err());
    p.assets[0].contracts[0].enabled = false;
    let mut another = p.assets[0].clone();
    another.symbol = "XAGUSDT".into();
    p.assets.push(another);
    assert!(fees.apply(&mut p).is_err());
    assert_eq!(p.assets[0].contracts[2].taker_fee_bp, 1.75);
    p.assets.pop();
    fees.apply(&mut p).unwrap();
    assert_eq!(p.assets[0].contracts[2].maker_fee_bp, -0.2);
    assert_eq!(p.assets[0].contracts[1].taker_fee_bp, 0.96);
}
