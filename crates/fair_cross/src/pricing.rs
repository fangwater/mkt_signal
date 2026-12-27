use crate::{
    basis::{self, Fast, Minutes},
    cross_section::{Adjustment, Candidate, History, UsFeatures, UsMarket},
    fair_price::FairPrice,
    transmission::Horizon,
    Bar, BasePrice, Baseline, Counts, Forecast, Prediction, Prior, Scores, Spot, Top, VenueStats,
    HORIZONS, MAX_AGE,
};
use anyhow::{ensure, Result};
use serde::Serialize;
use std::collections::BTreeMap;

/// 分所模型的序号与研究端一致。外部 TfMsg 使用另一组序号，由接入端翻译。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Venue {
    Bitget = 0,
    Gate = 1,
    Spot = 2,
}

pub struct Setup<'a> {
    pub day: &'a str,
    pub asset: &'a str,
    pub instrument: &'a str,
    pub peers: &'a BTreeMap<String, i8>,
    pub asset_id: usize,
    pub bitget: bool,
    pub gate: bool,
    pub spot_scale: Option<f64>,
    pub replay: bool,
}

#[derive(Debug, Copy, Clone, Serialize)]
pub struct Inputs {
    /// 本合约盘口、价格变化和主动成交，列序见 COLUMNS。
    micro_trend: [f32; 12],
    /// 相关 Binance 永续合约的有向盘口失衡与价格动量。
    bn_basket_imbalance: f32,
    bn_basket_momentum: f32,
}
impl Inputs {
    pub fn checked(x: &[f32]) -> Option<Self> {
        let micro_trend: [f32; 12] = x.get(..12)?.try_into().ok()?;
        let (i, m) = (*x.get(12)?, *x.get(13)?);
        (micro_trend.iter().all(|v| v.abs() <= 12.) && i.abs() <= 1.000001 && m.abs() <= 50.)
            .then_some(Self {
                micro_trend,
                bn_basket_imbalance: i,
                bn_basket_momentum: m,
            })
    }
    pub(crate) fn vector(self) -> [f64; 14] {
        let mut x = [0.; 14];
        x[..12].copy_from_slice(&self.micro_trend.map(f64::from));
        x[12] = self.bn_basket_imbalance.into();
        x[13] = self.bn_basket_momentum.into();
        x
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct Price {
    pub decision_us: i64,
    pub bn: Top,
    pub status: &'static str,
    pub inputs: Option<Inputs>,
    pub fair_price_100ms: Option<Prediction>,
    pub fair_price_16ms: Option<Prediction>,
    pub baseline: Option<BasePrice>,
    pub spot: Option<Spot>,
    pub us: Option<UsFeatures>,
    pub bitget: Option<LegPrice>,
    pub gate: Option<LegPrice>,
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct LegPrice {
    pub status: &'static str,
    pub quote: Option<Top>,
    pub slow_bp: Option<f64>,
    pub basis_bp: Option<f64>,
    pub fair_price: Option<f64>,
    pub baseline_fair: Option<f64>,
    pub us_buy: Option<Adjustment>,
    pub us_sell: Option<Adjustment>,
    /// 买、卖两侧，已加一次 Basis。行情缺路或未热身时使用原 fair_price。
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_fair: Option<[crate::Reference; 2]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transmission: Option<[Option<Forecast>; 7]>,
}
#[derive(Serialize)]
pub struct Stats {
    pub fair_price_100ms: Option<(Counts, Scores)>,
    pub fair_price_16ms: Option<(Counts, Scores)>,
    pub bitget: Option<[VenueStats; 7]>,
    pub gate: Option<[VenueStats; 7]>,
}

struct Leg {
    book: Option<Top>,
    bars: Minutes,
    fast: Fast,
    windows: [Horizon; 7],
    last: Option<i64>,
    overlay: crate::overlay::Overlay,
}
impl Leg {
    fn new() -> Self {
        Self {
            book: None,
            bars: Minutes::default(),
            fast: Fast::default(),
            windows: HORIZONS.map(Horizon::new),
            last: None,
            overlay: crate::overlay::Overlay::new(),
        }
    }
    fn reset(&mut self) {
        self.book = None;
        self.bars.reset();
        self.fast = Fast::default();
        self.last = None;
        self.overlay.reset();
        for w in &mut self.windows {
            w.reset();
        }
    }
    fn price(
        &mut self,
        venue: usize,
        p: &Price,
        stop: i64,
        us: Option<&UsMarket>,
        asset: usize,
    ) -> LegPrice {
        let now = p.decision_us;
        self.bars.anchor(p.bn);
        let slow = self.bars.slow(now);
        let basis = self.fast.update(now, slow, Some(p.bn), self.book);
        let mut r = LegPrice {
            status: "missing_l1",
            quote: self.book,
            slow_bp: slow,
            basis_bp: basis,
            fair_price: None,
            baseline_fair: None,
            us_buy: None,
            us_sell: None,
            decision_fair: None,
            transmission: None,
        };
        let Some(book) = self.book else { return r };
        if !book.fresh(now, MAX_AGE) {
            r.status = "stale_l1";
            return r;
        }
        let Some(b) = basis else {
            r.status = if slow.is_none() {
                "insufficient_bars"
            } else {
                "basis_warmup"
            };
            return r;
        };
        r.status = p.status;
        if let Some(base) = p.baseline {
            let fair =
                base.microprice * (1. + 1e-4 * (base.micro_trend_bp + base.cross_section_bp + b));
            r.baseline_fair = Some(fair);
            if let Some(us) = us {
                let assess = |side, l1| {
                    us.assess(
                        asset,
                        now,
                        Candidate {
                            bn: p.bn,
                            base,
                            venue,
                            side,
                            l1,
                            fair,
                        },
                        p.us,
                    )
                };
                r.us_buy = Some(assess(1., book.bid));
                r.us_sell = Some(assess(-1., book.ask));
            }
        }
        if let Some(d) = p.fair_price_100ms {
            let z = d.online_bp;
            r.fair_price = Some(p.bn.mid() * (1. + 1e-4 * (z + b)));
            if self.last.is_none_or(|t| now - t >= 50_000) {
                self.last = Some(now);
                let x = b - 1e4 * (book.mid() / p.bn.mid() - 1.);
                r.transmission = Some(
                    self.windows
                        .each_mut()
                        .map(|w| w.sample(now, stop, book, x, z)),
                );
            }
        }
        r
    }
}

struct SpotState {
    scale: f64,
    book: Option<Top>,
    bars: Minutes,
}
/// 每个标的独占一个实例。盘口与分钟预热不依赖于模型覆盖率。
pub struct Pricing {
    asset: usize,
    start: i64,
    stop: i64,
    fair_price: Option<[FairPrice; 2]>,
    online: bool,
    base: Option<Baseline>,
    prev: Option<Top>,
    legs: [Option<Leg>; 2],
    spot: Option<SpotState>,
    history: History,
}
impl Pricing {
    /// 当天从空矩阵学习，不读盘前五日文件，不跳过分钟 Basis、成交和截面检查。
    pub fn online(s: Setup<'_>) -> Result<Self> {
        Self::online_with_basis_min_periods(s, basis::DEFAULT_MIN_PERIODS)
    }
    /// 只改变卫星所 Slow Basis 的启动门槛。保留 15 分钟窗口、Spot 和定价标签检查。
    pub fn online_with_basis_min_periods(s: Setup<'_>, min_periods: u8) -> Result<Self> {
        ensure!(
            (1..=15).contains(&min_periods),
            "basis_min_periods must be in 1..=15"
        );
        let mut p = Self::new(s, None, None)?;
        for leg in p.legs.iter_mut().flatten() {
            leg.bars = Minutes::new(min_periods);
        }
        p.fair_price = Some(FairPrice::online()?);
        p.online = true;
        Ok(p)
    }
    pub fn basis_min_periods(&self) -> u8 {
        self.legs
            .iter()
            .flatten()
            .next()
            .expect("configured execution venue")
            .bars
            .min_periods()
    }
    pub fn is_online(&self) -> bool {
        self.online
    }

    pub fn new(s: Setup<'_>, prior: Option<&Prior>, base: Option<Baseline>) -> Result<Self> {
        ensure!(s.gate || s.bitget, "no comparable execution venue");
        ensure!(
            s.spot_scale.is_none_or(|c| c.is_finite() && c > 0.),
            "invalid Spot conversion"
        );
        ensure!(
            s.peers
                .iter()
                .all(|(sym, sign)| sym != s.asset && matches!(sign, -1 | 1)),
            "invalid signed peer"
        );
        let day = crate::midnight(s.day)?;
        let (start, stop, fair_price) = if let Some(p) = prior {
            p.check(
                s.day,
                s.asset,
                s.instrument,
                s.peers,
                s.replay,
                base.as_ref(),
            )?;
            (
                p.start_ms.max(p.available_ms) * 1000,
                p.stop_ms * 1000,
                Some([FairPrice::new(p, 0)?, FairPrice::new(p, 1)?]),
            )
        } else {
            ensure!(base.is_none(), "baseline requires a validated session");
            (day, day + crate::DAY_US, None)
        };
        Ok(Self {
            asset: s.asset_id,
            start,
            stop,
            fair_price,
            online: false,
            base,
            prev: None,
            legs: [s.bitget.then(Leg::new), s.gate.then(Leg::new)],
            spot: s.spot_scale.map(|scale| SpotState {
                scale,
                book: None,
                bars: Minutes::default(),
            }),
            history: History::new(2048),
        })
    }
    pub fn reset_leg(&mut self, v: Venue) {
        if v == Venue::Spot {
            if let Some(s) = &mut self.spot {
                for leg in self.legs.iter_mut().flatten() {
                    leg.overlay.reset();
                }
                s.book = None;
                s.bars = Minutes::default();
            }
        } else if let Some(l) = &mut self.legs[v as usize] {
            l.reset();
        }
    }
    pub fn reset_extra_inputs(&mut self) {
        for leg in self.legs.iter_mut().flatten() {
            leg.overlay.reset();
        }
    }
    /// 本次预测使用的系数仍在 beta 中。成熟标签只会影响下个起点。
    pub fn coefficients(&self) -> Option<[f64; 14]> {
        self.fair_price.as_ref().map(|c| c[0].coefficients())
    }
    pub fn contributions(&self, x: Inputs) -> Option<[f64; 14]> {
        self.fair_price
            .as_ref()
            .map(|c| c[0].contributions(x.vector()))
    }
    pub fn reset(&mut self) {
        self.history.clear();
        self.prev = None;
        if let Some(cs) = &mut self.fair_price {
            for c in cs {
                c.reset();
            }
        }
        for v in [Venue::Spot, Venue::Gate, Venue::Bitget] {
            self.reset_leg(v);
        }
    }
    pub fn expire(&mut self, now: i64) {
        if now >= self.stop {
            self.reset();
            return;
        }
        if let Some(cs) = &mut self.fair_price {
            for c in cs {
                c.expire(now);
            }
        }
        for l in self.legs.iter_mut().flatten() {
            for w in &mut l.windows {
                w.expire(now);
            }
        }
    }
    /// 配对分钟的收盘价按该市场原单位输入，anchor 为 Binance 合约中价。
    pub fn bar(&mut self, venue: Venue, now: i64, mut b: Bar) -> bool {
        if venue == Venue::Spot {
            return self.spot.as_mut().is_some_and(|s| {
                b.close *= s.scale;
                s.bars.add(now, b)
            });
        }
        self.legs[venue as usize]
            .as_mut()
            .is_some_and(|l| l.bars.add(now, b))
    }
    pub fn trade(&mut self, v: Venue, now: i64, source: i64, price: f64, qty: f64) -> bool {
        if source <= 0
            || source > now
            || now - source > MAX_AGE
            || !price.is_finite()
            || !qty.is_finite()
            || price <= 0.
            || qty <= 0.
        {
            return false;
        }
        if v == Venue::Spot {
            let Some(s) = &mut self.spot else {
                return false;
            };
            s.bars.trade(source, s.scale * price, qty);
        } else {
            let Some(l) = &mut self.legs[v as usize] else {
                return false;
            };
            l.bars.trade(source, price, qty);
        }
        true
    }
    pub fn quote(&mut self, v: Venue, now: i64, mut q: Top) -> bool {
        if !q.valid() || !q.fresh(now, basis::LEG_AGE) {
            self.reset_leg(v);
            return false;
        }
        if v == Venue::Spot {
            let Some(s) = &mut self.spot else {
                return false;
            };
            q.bid *= s.scale;
            q.ask *= s.scale;
            if !q.valid() || s.book.is_some_and(|p| p.source_us > q.source_us) {
                self.reset_leg(v);
                return false;
            }
            s.book = Some(q);
        } else {
            let Some(l) = &mut self.legs[v as usize] else {
                return false;
            };
            if l.book.is_some_and(|p| p.source_us > q.source_us) {
                l.reset();
                return false;
            }
            if now < self.stop {
                for w in &mut l.windows {
                    w.confirm(l.book, q, now);
                }
            }
            l.book = Some(q);
            l.fast.update(now, l.bars.slow(now), self.prev, l.book);
        }
        true
    }
    /// Binance 已输出的同一撮合时刻又收到更高序号。调用方检查序号和可见时钟。
    /// 只修正此刻起可见的盘口。严格越过终点时再结算标签，旧起点不重复预测或学习。
    pub fn revise_binance(&mut self, now: i64, bn: Top) -> bool {
        if now >= self.stop
            || !bn.valid()
            || !bn.fresh(now, MAX_AGE)
            || self.prev.is_none_or(|q| q.source_us != bn.source_us)
        {
            return false;
        }
        for leg in self.legs.iter_mut().flatten() {
            // 只更新尚未封口的分钟。Fast 先按旧价差积分到 now，再切换到新价差。
            leg.bars.anchor(bn);
            leg.fast.update(now, leg.bars.slow(now), Some(bn), leg.book);
        }
        if let Some(s) = &mut self.spot {
            s.bars.anchor(bn);
        }
        self.history.push(now, Some(bn));
        self.prev = Some(bn);
        true
    }
    /// 只在目标合约的源毫秒闭合后调用。缺少因子也可由完整 L1 确认旧起点。
    pub fn binance(
        &mut self,
        now: i64,
        bn: Top,
        inputs: Result<Inputs, &'static str>,
        us: Option<&UsMarket>,
    ) -> Option<Price> {
        if !bn.valid()
            || bn.source_us > now
            || self
                .prev
                .is_some_and(|q| q.source_us / 1000 >= bn.source_us / 1000)
        {
            self.reset();
            return None;
        }
        if now >= self.stop {
            self.expire(now);
        }
        let mut status = if !(self.start..self.stop).contains(&now) {
            "outside_session"
        } else if !bn.fresh(now, MAX_AGE) {
            "stale_bn"
        } else if let Err(reason) = inputs {
            reason
        } else if self.fair_price.is_none() {
            "missing_prior"
        } else {
            "ok"
        };
        let x = inputs.ok().filter(|_| status == "ok").map(Inputs::vector);
        let [fair_price_100ms, fair_price_16ms] = if let Some(cs) = &mut self.fair_price {
            cs.each_mut()
                .map(|c| c.tick(now, self.stop, bn, self.prev, x.as_ref()))
        } else {
            [None, None]
        };
        if status == "ok" && fair_price_100ms.is_none() {
            status = if self.online && now + 100_000 < self.stop {
                "online_warmup"
            } else {
                "end_of_session"
            };
        }
        let baseline = self
            .base
            .as_ref()
            .zip(x.as_ref())
            .map(|(b, x)| b.price(bn, x));
        let spot = self.spot.as_mut().map(|s| {
            s.bars.anchor(bn);
            basis::spot(now, bn, s.book, &mut s.bars)
        });
        let mut price = Price {
            decision_us: now,
            bn,
            status,
            inputs: inputs.ok(),
            fair_price_100ms,
            fair_price_16ms,
            baseline,
            spot,
            us: us.and_then(|u| u.features(self.asset, now, bn, &self.history)),
            bitget: None,
            gate: None,
        };
        price.bitget = self.legs[0]
            .as_mut()
            .map(|l| l.price(0, &price, self.stop, us, self.asset));
        price.gate = self.legs[1]
            .as_mut()
            .map(|l| l.price(1, &price, self.stop, us, self.asset));
        for (leg, value) in self
            .legs
            .iter_mut()
            .zip([&mut price.bitget, &mut price.gate])
        {
            if let (Some(l), Some(r)) = (leg, value) {
                let c = fair_price_100ms.zip(r.fair_price).map(|(d, f)| {
                    (
                        d,
                        f,
                        spot.and_then(|s| s.residual_bp),
                        [r.us_buy, r.us_sell],
                    )
                });
                r.decision_fair = l.overlay.tick(now, bn, self.prev, c);
            }
        }
        self.history.push(now, bn.fresh(now, MAX_AGE).then_some(bn));
        self.prev = Some(bn);
        Some(price)
    }
    pub fn stats(&self) -> Stats {
        let [bitget, gate] = self
            .legs
            .each_ref()
            .map(|l| l.as_ref().map(|l| l.windows.each_ref().map(Horizon::stats)));
        Stats {
            fair_price_100ms: self.fair_price.as_ref().map(|c| c[0].stats()),
            fair_price_16ms: self.fair_price.as_ref().map(|c| c[1].stats()),
            bitget,
            gate,
        }
    }
}
