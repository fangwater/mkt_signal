use fair_cross::{
    cross_section::{UsMarket, INPUTS},
    *,
};
use serde_json::{json, Value};

pub const DAY: &str = "2026-09-30";
pub fn time() -> i64 {
    midnight(DAY).unwrap() + 48_600_000_000
}
pub fn book(source_us: i64, mid: f64) -> Top {
    Top {
        source_us,
        bid: mid - 0.01,
        ask: mid + 0.01,
        bid_size: 3.,
        ask_size: 1.,
    }
}
pub fn inputs(z: f32) -> Inputs {
    let mut x = [0.; 14];
    x[0] = z;
    x[12] = 0.5;
    Inputs::checked(&x).unwrap()
}
pub fn prior() -> Prior {
    let mut g = [[0.; 14]; 14];
    for (i, row) in g.iter_mut().enumerate() {
        row[i] = 1.;
    }
    let mut b = [[0.; 2]; 14];
    b[0] = [1.025, -1.025];
    Prior {
        version: "direct14-decision-v1".into(),
        status: "shadow".into(),
        clock: "decision_to_source".into(),
        day: DAY.into(),
        symbol: "A".into(),
        instrument: "AUSDT".into(),
        peers: [("B".into(), 1)].into(),
        history: (21..=25).map(|d| format!("2026-09-{d}")).collect(),
        columns: COLUMNS.map(str::to_owned).into(),
        primary_ms: 100,
        horizons_ms: FAIR_PRICE_MS,
        half_life_ms: 1_800_000,
        start_ms: time() / 1000,
        stop_ms: time() / 1000 + 120_000,
        available_ms: time() / 1000,
        historical_fixture: true,
        gram: g,
        cross: b,
    }
}
pub fn pricing() -> Pricing {
    let p = prior();
    let mut local = [0.; 12];
    local[0] = 2.;
    let base = Baseline {
        day: DAY.into(),
        symbol: "A".into(),
        status: "shadow".into(),
        peers: p.peers.clone(),
        history: p.history.clone(),
        horizon: "u16".into(),
        local,
        peer: [2., 0.],
    };
    let mut model = Pricing::new(
        Setup {
            day: DAY,
            asset: "A",
            instrument: "AUSDT",
            peers: &p.peers,
            asset_id: 0,
            gate: true,
            bitget: true,
            spot_scale: Some(2.),
            replay: true,
        },
        Some(&p),
        Some(base),
    )
    .unwrap();
    for i in (0..12).rev() {
        for v in [Venue::Gate, Venue::Bitget, Venue::Spot] {
            let close = match v {
                Venue::Gate => 100.02,
                Venue::Bitget => 99.99,
                Venue::Spot => 50.,
            };
            assert!(model.bar(
                v,
                time(),
                Bar {
                    end_us: time() - i * 60_000_000,
                    close,
                    anchor: 100.,
                    turnover: 1.
                }
            ));
        }
    }
    model
}
pub fn release() -> Value {
    let fit = |full: bool| {
        let fields: Vec<_> = INPUTS
            .iter()
            .enumerate()
            .filter(|(i, _)| full || *i <= 14 || *i == 18)
            .map(|(_, s)| s)
            .collect();
        let n = fields.len();
        let mut beta = vec![0.; n + 1];
        beta[0] = 2.;
        if full {
            beta[18] = 1.;
        }
        json!({"day":DAY,"mu":vec![0.;n],"sd":vec![1.;n],"fields":fields,"beta":beta})
    };
    let pair = json!({"q":fit(true),"selfQ":fit(false)});
    json!({"day":DAY,"trained_through":"2026-09-29","format":"peer_strategy_v1","automatic_actions":false,
        "config":{"enabled":true,"profile_days":5,"min_observations":100,"min_score_days":5,"normal_ms":500,
        "slow_ms":1000,"max_age_ms":500,"maker_cost_bp":1.65},"open_us":0,"close_us":DAY_US,
        "models":{"500":pair,"1000":pair},"roster":[{"day":DAY,"symbol":"A","through":"2026-09-29",
        "prior_days":6,"scored_through":"2026-09-29","liquidity":"MID","transmission":"MID",
        "prior_sse_gain":1.0,"ms":500,"reason":"eligible"}]})
}
pub fn market() -> UsMarket {
    let map = json!({"ric":{"A":"A.O","B":"B.O","C":"C.O","QQQ":"QQQ.O"},"routes":{"A":{"self":[["A",1]],"peer":[["B",-1],["C",1]],"index":[["QQQ",1]]}}});
    UsMarket::load(
        DAY,
        &["A".into()],
        serde_json::from_value(release()).unwrap(),
        serde_json::from_value(map).unwrap(),
    )
    .unwrap()
}
