use cqg::{
    contract::{ContractKey, ContractRules, ExchangeListing, ExchangeMap, SessionContracts},
    decimal::DecimalValue,
    price::{Direction, ExactPrice, PriceGrid, PriceScale},
    proto::metadata_2::{ContractMetadata, ExchangeMetadata, TickSizeByPrice},
};
use symbol_utils::TradingVenue;

#[test]
fn fractional_and_decimal_scales_are_exact() {
    for (double, denominator) in [(0.25, 4), (0.03125, 32), (0.1, 10)] {
        let scale = PriceScale::new(double).unwrap();
        for wire in [i64::MIN, -117, -1, 0, 1, 117, i64::MAX] {
            let price = scale.scaled_to_correct(wire).unwrap();
            assert_eq!(
                price,
                ExactPrice::from_ratio(wire.into(), denominator).unwrap()
            );
            assert_eq!(scale.correct_to_scaled(price).unwrap(), wire);
        }
    }
    let scale = PriceScale::new(0.1).unwrap();
    assert!(scale
        .correct_to_scaled(ExactPrice::from_ratio(3, 4).unwrap())
        .is_err());
    assert!(scale
        .correct_to_scaled(ExactPrice::from_ratio(i128::MAX, 1).unwrap())
        .is_err());
    assert!(PriceScale::new(1e25)
        .unwrap()
        .scaled_to_correct(i64::MAX)
        .is_err());
    for value in [0.0, -0.25, f64::NAN, f64::INFINITY, 1e-100] {
        assert!(PriceScale::new(value).is_err());
    }
}

#[test]
fn signed_tick_bands_and_snapping() {
    let band = |boundary_price, tick_size, tick_value| TickSizeByPrice {
        boundary_price,
        tick_size,
        tick_value,
    };
    let bands = [
        band(2.0, 0.5, 10.0),
        band(0.0, 0.25, 5.0),
        band(-2.0, 1.0, 20.0),
        band(-4.0, 2.0, 40.0),
    ];
    let scale = PriceScale::new(0.125).unwrap();
    let grid = PriceGrid::new(scale, 0.25, 5.0, &bands).unwrap();

    for wire in [-48, -32, -24, -16, -14, -2, 0, 2, 14, 16, 20, 24] {
        grid.validate_scaled(wire).unwrap();
    }
    for wire in [-40, -31, -18, -15, -1, 1, 15, 18] {
        assert!(grid.validate_scaled(wire).is_err());
    }
    for (wire, amount) in [(-32, 40), (-16, 20), (0, 5), (16, 10)] {
        assert_eq!(grid.tick_value_at(wire).unwrap().ratio(), (amount, 1));
    }
    for (candidate, down, up) in [
        (-4.1, -48, -32),
        (-2.1, -24, -16),
        (-1.92, -16, -14),
        (-0.1, -2, 0),
        (0.0, 0, 0),
        (1.9, 14, 16),
        (2.1, 16, 20),
    ] {
        assert_eq!(grid.snap(candidate, Direction::Down).unwrap(), down);
        assert_eq!(grid.snap(candidate, Direction::Up).unwrap(), up);
    }
    assert!(PriceGrid::new(scale, 0.2, 5.0, &[]).is_err());
    assert!(PriceGrid::new(
        scale,
        0.25,
        5.0,
        &[band(0.0, 0.25, 5.0), band(-0.0, 0.5, 10.0)]
    )
    .is_err());
    let positive_only = PriceGrid::new(scale, 0.25, 5.0, &[band(2.0, 0.5, 10.0)]).unwrap();
    assert!(positive_only.snap(1.9, Direction::Up).is_err());
    assert_eq!(positive_only.snap(2.1, Direction::Down).unwrap(), 16);
}

#[test]
fn snap_recovers_unique_double_and_rejects_colliding_legal_prices() {
    let grid = PriceGrid::new(PriceScale::new(0.03125).unwrap(), 0.03125, 1.0, &[]).unwrap();
    assert_eq!(grid.snap(100.03125, Direction::Down).unwrap(), 3201);
    assert_eq!(grid.snap(-100.02, Direction::Down).unwrap(), -3201);
    assert_eq!(grid.snap(-100.02, Direction::Up).unwrap(), -3200);

    let grid = PriceGrid::new(
        PriceScale::new(0.3333333333333333).unwrap(),
        0.3333333333333333,
        1.0,
        &[],
    )
    .unwrap();
    assert_eq!(grid.snap(1.3333333333333333, Direction::Down).unwrap(), 4);
    assert_eq!(grid.snap(1.3333333333333333, Direction::Up).unwrap(), 4);
    let grid = PriceGrid::new(PriceScale::new(1.0).unwrap(), 1.0, 1.0, &[]).unwrap();
    assert!(grid.snap(9_007_199_254_740_992.0, Direction::Up).is_err());
    assert!(grid
        .snap(-9_007_199_254_740_992.0, Direction::Down)
        .is_err());
    assert!(grid.snap(f64::NAN, Direction::Down).is_err());
    assert!(grid.snap(1e22, Direction::Down).is_err());
}

#[test]
fn stable_keys_and_session_id_reset() {
    for name in ["CME", "CBOT", "NYMEX", "COMEX"] {
        let key_string = format!("{name}:eP-Z_26");
        let key = key_string.parse::<ContractKey>().unwrap();
        assert_eq!(key.symbol(), "eP-Z_26");
        assert_eq!(key.to_string(), key_string);
    }
    for invalid in ["OTHER:EPZ26", "CME", "CME:", "CME:EP?0"] {
        assert!(invalid.parse::<ContractKey>().is_err());
    }
    let cme: ContractKey = "CME:EPZ26".parse().unwrap();
    let cbot: ContractKey = "CBOT:EPZ26".parse().unwrap();
    let mut contracts = SessionContracts::default();
    contracts.bind(7, cme.clone()).unwrap();
    contracts.bind(7, cme.clone()).unwrap();
    assert!(contracts.bind(8, cme.clone()).is_err());
    assert!(contracts.bind(7, cbot.clone()).is_err());
    assert_eq!(contracts.key(7), Some(&cme));
    contracts.reset();
    assert_eq!(contracts.key(7), None);
    assert_eq!(contracts.contract_id(&cme), None);
    contracts.bind(8, cme.clone()).unwrap();
    contracts.bind(7, cbot.clone()).unwrap();
    assert_eq!(contracts.key(7), Some(&cbot));
    assert_eq!(contracts.contract_id(&cme), Some(8));
}

#[test]
fn rules_require_explicit_exchange_and_integer_increment() {
    let venue = TradingVenue::CbotFutures;
    let map = ExchangeMap::new([ExchangeListing {
        exchange_id: 15,
        abbreviation: "fixture-CBOT".into(),
        venue,
    }])
    .unwrap();
    let exchange = ExchangeMetadata {
        exchange_id: Some(15),
        abbreviation: Some("fixture-CBOT".into()),
        ..Default::default()
    };
    assert_eq!(map.venue_for_abbreviation("fixture-CBOT").unwrap(), venue);
    assert_eq!(map.validate_exchange_metadata(&exchange).unwrap(), venue);
    assert!(map.venue_for_abbreviation("CBOT").is_err());
    assert!(map
        .validate_exchange_metadata(&ExchangeMetadata {
            abbreviation: Some("CBOT".into()),
            ..exchange
        })
        .is_err());

    let quantity = |significand, exponent| DecimalValue {
        significand,
        exponent,
    };
    let mut metadata = ContractMetadata {
        contract_id: 7,
        contract_symbol: Some("Zb-Z_26".into()),
        exchange_id: Some(15),
        dialect_contract_symbol: "Other-Symbol".into(),
        correct_price_scale: 0.03125,
        tick_size: 0.03125,
        tick_value: 31.25,
        currency: "USD".into(),
        cfi_code: "FXXXXX".into(),
        maturity_month_year: Some("Z26".into()),
        trade_size_increment: Some(quantity(200, -2).to_proto()),
        ..Default::default()
    };
    let rules = ContractRules::from_metadata(&metadata, &map).unwrap();
    assert_eq!(rules.key.to_string(), "CBOT:Zb-Z_26");
    assert_eq!(rules.currency, "USD");
    assert_eq!(rules.prices.minimum_tick_value().ratio(), (125, 4));
    assert_eq!(rules.validate_order_qty(quantity(40, -1)).unwrap(), 4);
    assert!(rules.validate_order_qty(quantity(3, 0)).is_err());
    assert!(rules.validate_order_qty(quantity(0, 0)).is_err());
    metadata.exchange_id = Some(99);
    assert!(ContractRules::from_metadata(&metadata, &map).is_err());
    metadata.exchange_id = Some(15);
    for increment in [
        None,
        Some(quantity(0, 0).to_proto()),
        Some(quantity(15, -1).to_proto()),
    ] {
        metadata.trade_size_increment = increment;
        assert!(ContractRules::from_metadata(&metadata, &map).is_err());
    }
}
