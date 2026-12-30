//! 美股截面只读增量。组内计划成员作分母，信号严格早于决策，方向只签一次。
use crate::{midnight, BasePrice, Top, DAY_US, MAX_AGE};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

pub const INPUTS: [&str; 22] = [
    "v",
    "side",
    "bn_age",
    "bn_gap",
    "bn_skew",
    "bn_spread",
    "signed_local",
    "signed_peer",
    "bn_back100",
    "bn_back500",
    "s100_self_ok",
    "s100_self_r100",
    "s100_self_r500",
    "s100_self_imb",
    "s100_peer_ok",
    "s100_peer_r100",
    "s100_peer_r500",
    "s100_peer_imb",
    "s100_index_ok",
    "s100_index_r100",
    "s100_index_r500",
    "s100_index_imb",
];
const SELF: [usize; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 18];

#[derive(Deserialize)]
struct Regression {
    day: String,
    fields: Vec<String>,
    mu: Vec<f64>,
    sd: Vec<f64>,
    beta: Vec<f64>,
}
impl Regression {
    fn check(&self, day: &str, cols: &[usize]) -> Result<()> {
        ensure!(
            self.day == day
                && self
                    .fields
                    .iter()
                    .map(String::as_str)
                    .eq(cols.iter().map(|&i| INPUTS[i]))
                && self.mu.len() == cols.len()
                && self.sd.len() == cols.len()
                && self.beta.len() == cols.len() + 1
                && self.mu.iter().chain(&self.beta).all(|v| v.is_finite())
                && self.sd.iter().all(|&v| v.is_finite() && v > 0.),
            "wrong US feature order, session or coefficients"
        );
        Ok(())
    }
    fn score(&self, x: &[f64; 22], cols: &[usize]) -> f64 {
        cols.iter().enumerate().fold(self.beta[0], |y, (j, &i)| {
            y + self.beta[j + 1] * ((x[i] - self.mu[j]) / self.sd[j]).clamp(-4., 4.)
        })
    }
}
const ALL: [usize; 22] = [
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
];
#[derive(Deserialize)]
struct Pair {
    #[serde(rename = "selfQ")]
    base: Regression,
    q: Regression,
}

#[derive(Deserialize)]
struct Config {
    enabled: bool,
    profile_days: usize,
    min_observations: usize,
    min_score_days: usize,
    normal_ms: i64,
    slow_ms: i64,
    max_age_ms: i64,
    maker_cost_bp: f64,
}
#[derive(Deserialize)]
struct Daily {
    day: String,
    through: String,
    symbol: String,
    liquidity: String,
    transmission: String,
    prior_days: usize,
    scored_through: String,
    prior_sse_gain: f64,
    ms: i64,
    reason: String,
}
#[derive(Deserialize)]
pub struct Release {
    day: String,
    trained_through: String,
    format: String,
    automatic_actions: bool,
    open_us: i64,
    close_us: i64,
    config: Config,
    models: BTreeMap<String, Pair>,
    roster: Vec<Daily>,
}
#[derive(Deserialize)]
pub struct Mapping {
    ric: BTreeMap<String, String>,
    routes: BTreeMap<String, Groups>,
}
#[derive(Deserialize)]
struct Groups {
    #[serde(rename = "self")]
    own: Vec<(String, i8)>,
    peer: Vec<(String, i8)>,
    index: Vec<(String, i8)>,
}
struct Route {
    groups: [Vec<(usize, f64)>; 3],
    ms: i64,
    reason: &'static str,
}

// 按策略实际可见时间存储。无效行情覆盖前值，不能继续沿用失效前的盘口。
pub(crate) struct History(VecDeque<(i64, Option<Top>)>);
impl History {
    pub fn new(cap: usize) -> Self {
        Self(VecDeque::with_capacity(cap))
    }
    pub fn clear(&mut self) {
        self.0.clear()
    }
    pub fn push(&mut self, t: i64, q: Option<Top>) {
        if self.0.back().is_some_and(|s| s.0 == t) {
            self.0.pop_back();
        }
        if self.0.len() == self.0.capacity() {
            self.0.pop_front();
        }
        self.0.push_back((t, q));
    }
    pub fn at(&self, t: i64, strict: bool) -> Option<Top> {
        let i = self
            .0
            .partition_point(|&(s, _)| s < t || (!strict && s == t));
        let &(stamp, book) = self.0.get(i.checked_sub(1)?)?;
        if t - stamp > MAX_AGE {
            None
        } else {
            book
        }
    }
}

pub struct UsMarket {
    start: i64,
    end: i64,
    enabled: bool,
    cost: f64,
    models: [Pair; 2],
    routes: Vec<Option<Route>>,
    symbols: HashMap<String, usize>,
    books: Vec<History>,
    latest: Vec<i64>,
}
#[derive(Clone, Copy, Serialize, Debug)]
pub struct Adjustment {
    pub status: &'static str,
    pub horizon_ms: i64,
    pub self_bp: Option<f64>,
    pub full_bp: Option<f64>,
    /// 有向的完整截面预测减同名对照，正值支持该侧 Maker。
    pub us_adjustment_bp: f64,
    pub fair: f64,
    pub margin_bp: f64,
    /// 原两段模型中的 Binance 篮子分数，按当前方向签名。
    pub bn_basket_score_bp: f64,
}
#[derive(Clone, Copy, Debug, Serialize)]
pub struct UsFeatures {
    /// 两端报价均可见时才有值，严格区分无数据和价格未变。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub self_move_100ms_bp: Option<f64>,
    /// 同名证券对照，按覆盖率、100 ms 和 500 ms 变动、失衡排列。
    pub self_quote: [f64; 4],
    /// 相关美股的覆盖率、两个回看时距的中价变动和盘口失衡。按计划成员数归一。
    pub us_basket_coverage: f64,
    pub us_basket_move_100ms: f64,
    pub us_basket_move_500ms: f64,
    pub us_basket_imbalance: f64,
    /// 指数 ETF 的对应四项。两组已签映射方向，Maker 方向只在估值时签一次。
    pub us_index_coverage: f64,
    pub us_index_move_100ms: f64,
    pub us_index_move_500ms: f64,
    pub us_index_imbalance: f64,
    pub bn_back_bp: [f64; 2],
}

impl UsMarket {
    pub fn load(
        day: &str,
        assets: &[String],
        mut p: Release,
        mut mapping: Mapping,
    ) -> Result<Self> {
        let start = midnight(day)?;
        let cfg = p.config;
        let past = |s: &str| midnight(s).is_ok_and(|t| t < start);
        ensure!(
            p.day == day
                && p.format == "peer_strategy_v1"
                && !p.automatic_actions
                && past(&p.trained_through)
                && 0 <= p.open_us
                && p.open_us < p.close_us
                && p.close_us <= DAY_US
                && (
                    cfg.profile_days,
                    cfg.min_observations,
                    cfg.min_score_days,
                    cfg.normal_ms,
                    cfg.slow_ms,
                    cfg.max_age_ms
                ) == (5, 100, 5, 500, 1000, 500)
                && cfg.maker_cost_bp.is_finite()
                && cfg.maker_cost_bp >= 0.,
            "invalid US release"
        );
        let models = [
            p.models.remove("500").context("missing 500 ms")?,
            p.models.remove("1000").context("missing 1000 ms")?,
        ];
        for pair in &models {
            pair.base.check(day, &SELF)?;
            pair.q.check(day, &ALL)?;
        }
        let mut roster = HashMap::new();
        for r in p.roster {
            ensure!(
                !r.symbol.is_empty()
                    && r.day == day
                    && past(&r.through)
                    && (r.prior_days == 0 || past(&r.scored_through))
                    && r.prior_sse_gain.is_finite(),
                "invalid roster date or gain"
            );
            let (l, t) = (r.liquidity.as_str(), r.transmission.as_str());
            let (ms, reason) = if [l, t].contains(&"WARM") {
                (0, "market_warmup")
            } else if (l, t) == ("HIGH", "HIGH") {
                (0, "high_liquidity_high_transmission")
            } else {
                ensure!(
                    [l, t].iter().all(|s| ["HIGH", "MID", "LOW"].contains(s)),
                    "invalid rank"
                );
                (
                    if (l, t) == ("LOW", "LOW") { 1000 } else { 500 },
                    if r.prior_days < 5 {
                        "score_warmup"
                    } else if r.prior_sse_gain <= 0. {
                        "no_prior_gain"
                    } else {
                        "eligible"
                    },
                )
            };
            ensure!(
                r.ms == ms && r.reason == reason && roster.insert(r.symbol, (ms, reason)).is_none(),
                "inconsistent US roster"
            );
        }
        let mut routes = Vec::with_capacity(assets.len());
        let mut symbols = HashMap::new();
        for symbol in assets {
            let Some(g) = mapping.routes.remove(symbol) else {
                routes.push(None);
                continue;
            };
            let (ms, reason) = roster.get(symbol).copied().unwrap_or((0, "unknown_symbol"));
            let mut groups: [Vec<(usize, f64)>; 3] = Default::default();
            let mut seen = HashSet::new();
            for (i, basket) in [g.own, g.peer, g.index].into_iter().enumerate() {
                for (s, sign) in basket {
                    ensure!(
                        !s.is_empty()
                            && s.len() <= 16
                            && s.is_ascii()
                            && mapping.ric.get(&s).is_some_and(|ric| !ric.is_empty())
                            && seen.insert(s.clone())
                            && (s == *symbol) == (i == 0)
                            && (i == 0 || matches!(s.as_str(), "SPY" | "QQQ") == (i == 2))
                            && matches!(sign, -1 | 1)
                            && (i != 0 || sign == 1),
                        "invalid or duplicate US component {s} for {symbol}"
                    );
                    let next = symbols.len();
                    let id = *symbols.entry(s).or_insert(next);
                    groups[i].push((id, sign as f64));
                }
            }
            routes.push(Some(Route { groups, ms, reason }));
        }
        let books = (0..symbols.len()).map(|_| History::new(4096)).collect();
        Ok(Self {
            start: start + p.open_us,
            end: start + p.close_us,
            enabled: cfg.enabled,
            cost: cfg.maker_cost_bp,
            models,
            routes,
            latest: vec![0; symbols.len()],
            symbols,
            books,
        })
    }
    pub fn eligible(&self, asset: usize) -> bool {
        self.enabled
            && self
                .routes
                .get(asset)
                .and_then(Option::as_ref)
                .is_some_and(|r| {
                    r.reason == "eligible" && (!r.groups[1].is_empty() || !r.groups[2].is_empty())
                })
    }
    pub fn reset(&mut self) {
        self.latest.fill(0);
        for b in &mut self.books {
            b.clear();
        }
    }
    pub fn quote(&mut self, ticker: &str, visible_us: i64, q: Option<Top>) {
        if let Some(&i) = self.symbols.get(ticker) {
            if let Some(t) = q
                .map(|v| v.source_us)
                .filter(|t| *t > 0 && *t <= visible_us)
            {
                if t < self.latest[i] {
                    return;
                }
                self.latest[i] = t;
            }
            self.books[i].push(
                visible_us,
                q.filter(|q| q.valid() && q.fresh(visible_us, MAX_AGE)),
            );
        }
    }
    pub(crate) fn features(
        &self,
        asset: usize,
        now: i64,
        bn: Top,
        history: &History,
    ) -> Option<UsFeatures> {
        let route = self.routes.get(asset)?.as_ref()?;
        let self_move_100ms_bp = route.groups[0].first().and_then(|&(i, sign)| {
            let h = &self.books[i];
            let current = h.at(now, true)?;
            let then = h.at(now - 100_000, true)?;
            (route.groups[0].len() == 1
                && current.fresh(now, MAX_AGE)
                && then.fresh(now - 100_000, MAX_AGE))
            .then(|| (1e4 * (current.mid() / then.mid()).ln()).clamp(-25., 25.) * sign)
        });
        let mut groups = [[0.; 4]; 3];
        for (g, values) in route.groups.iter().zip(groups.iter_mut()) {
            let n = g.len() as f64;
            for &(i, sign) in g {
                let h = &self.books[i];
                let Some(q) = h.at(now, true) else { continue };
                values[0] += 1. / n;
                for (j, lag) in [100_000, 500_000].into_iter().enumerate() {
                    if let Some(old) = h.at(now - lag, true) {
                        values[1 + j] +=
                            (1e4 * (q.mid() / old.mid()).ln()).clamp(-25., 25.) * sign / n;
                    }
                }
                values[3] += q.imbalance() * sign / n;
            }
        }
        let bn_back_bp = [100_000, 500_000].map(|lag| {
            history
                .at(now - lag, false)
                .map_or(0., |q| 1e4 * (bn.mid() / q.mid() - 1.))
        });
        let [us_basket_coverage, us_basket_move_100ms, us_basket_move_500ms, us_basket_imbalance] =
            groups[1];
        let [us_index_coverage, us_index_move_100ms, us_index_move_500ms, us_index_imbalance] =
            groups[2];
        Some(UsFeatures {
            self_move_100ms_bp,
            self_quote: groups[0],
            us_basket_coverage,
            us_basket_move_100ms,
            us_basket_move_500ms,
            us_basket_imbalance,
            us_index_coverage,
            us_index_move_100ms,
            us_index_move_500ms,
            us_index_imbalance,
            bn_back_bp,
        })
    }
    pub(crate) fn assess(
        &self,
        asset: usize,
        now: i64,
        candidate: Candidate,
        f: Option<UsFeatures>,
    ) -> Adjustment {
        let Candidate {
            bn,
            base,
            venue,
            side,
            l1,
            fair,
        } = candidate;
        let mut a = Adjustment {
            status: "unmapped",
            horizon_ms: 0,
            self_bp: None,
            full_bp: None,
            us_adjustment_bp: 0.,
            fair,
            bn_basket_score_bp: side * base.cross_section_bp,
            margin_bp: side * 1e4 * (fair - l1) / fair - self.cost,
        };
        let Some(r) = self.routes.get(asset).and_then(Option::as_ref) else {
            return a;
        };
        a.status = if !self.enabled {
            "disabled"
        } else if !(self.start..self.end).contains(&now) {
            "outside_session"
        } else if r.reason != "eligible" {
            r.reason
        } else {
            "no_cross_quote"
        };
        if !self.enabled || !(self.start..self.end).contains(&now) || r.reason != "eligible" {
            return a;
        }
        a.horizon_ms = r.ms;
        let Some(f) = f.filter(|f| f.us_basket_coverage > 0. || f.us_index_coverage > 0.) else {
            return a;
        };
        let mut x = [0.; 22];
        x[..10].copy_from_slice(&[
            venue as f64,
            side,
            ((now - bn.source_us) as f64 / 1000.).ln_1p(),
            side * 1e4 * (bn.mid() / l1 - 1.),
            side * bn.imbalance(),
            bn.spread_bp(),
            side * base.micro_trend_bp,
            side * base.cross_section_bp,
            side * f.bn_back_bp[0],
            side * f.bn_back_bp[1],
        ]);
        for (out, v) in x[10..].chunks_exact_mut(4).zip([
            f.self_quote,
            [
                f.us_basket_coverage,
                f.us_basket_move_100ms,
                f.us_basket_move_500ms,
                f.us_basket_imbalance,
            ],
            [
                f.us_index_coverage,
                f.us_index_move_100ms,
                f.us_index_move_500ms,
                f.us_index_imbalance,
            ],
        ]) {
            out.copy_from_slice(&[v[0], side * v[1], side * v[2], side * v[3]]);
        }
        let pair = &self.models[usize::from(r.ms == 1000)];
        let b = pair.base.score(&x, &SELF);
        let q = pair.q.score(&x, &ALL);
        let delta = q - b;
        let new = fair + side * bn.mid() * delta * 1e-4;
        if !new.is_finite() || new <= 0. {
            a.status = "bad_features";
            return a;
        }
        a.status = "active";
        a.self_bp = Some(b);
        a.full_bp = Some(q);
        a.us_adjustment_bp = delta;
        a.fair = new;
        a.margin_bp = side * 1e4 * (new - l1) / new - self.cost;
        a
    }
}
pub(crate) struct Candidate {
    pub bn: Top,
    pub base: BasePrice,
    pub venue: usize,
    pub side: f64,
    pub l1: f64,
    pub fair: f64,
}
