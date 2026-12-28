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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discovery: Option<crate::discovery::Snapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shared: Option<crate::shared::SharedPrice>,
}
#[derive(Debug, Clone, Copy, Serialize)]
pub struct LegPrice {
    pub status: &'static str,
    pub quote: Option<Top>,
    pub slow_bp: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intraday: Option<crate::spread::Intraday>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub discovery: Option<crate::discovery::Stats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shared: Option<crate::shared::Stats>,
}

struct Leg {
    book: Option<Top>,
    bars: Minutes,
    excursions: crate::spread::Rolling,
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
            excursions: Default::default(),
            fast: Fast::default(),
            windows: HORIZONS.map(Horizon::new),
            last: None,
            overlay: crate::overlay::Overlay::new(),
        }
    }
    fn reset(&mut self) {
        self.book = None;
        self.bars.reset();
        self.excursions = Default::default();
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
        origin: bool,
    ) -> LegPrice {
        let now = p.decision_us;
        self.bars.anchor(p.bn);
        let slow = self.bars.slow(now);
        let basis = self.fast.update(now, slow, Some(p.bn), self.book);
        let raw = self
            .book
            .filter(|q| q.fresh(now, MAX_AGE) && p.bn.fresh(now, MAX_AGE))
            .map(|q| 1e4 * (q.mid() / p.bn.mid() - 1.));
        let intraday = self.excursions.update(now, self.bars.closed(slow), raw);
        let mut r = LegPrice {
            status: "missing_l1",
            quote: self.book,
            slow_bp: slow,
            intraday,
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
            if origin && self.last.is_none_or(|t| now - t >= 50_000) {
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
// 一个标的共享一份 Binance 预测。卫星所和 Spot 触发即时复核，不产生中心训练样本。
#[derive(Clone, Copy)]
struct Anchor {
    at: i64,
    status: &'static str,
    inputs: Option<Inputs>,
    main: Option<Prediction>,
    guard: Option<Prediction>,
    baseline: Option<BasePrice>,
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
    anchor: Option<Anchor>,
    legs: [Option<Leg>; 2],
    spot: Option<SpotState>,
    history: History,
    discovery: Option<Box<crate::discovery::Engine>>,
    day_us: i64,
    asset_name: String,
    shared: Option<Box<crate::shared::Pool>>,
    bybit: Option<Box<crate::shared::ReferenceBook>>,
}
impl Pricing {
    /// 当天从空矩阵学习，不读盘前五日文件，不跳过分钟 Basis、成交和截面检查。
    pub fn online(s: Setup<'_>) -> Result<Self> {
        Self::online_with_basis_min_periods(s, basis::DEFAULT_MIN_PERIODS)
    }
    /// 只改变卫星所 Slow Basis 的启动门槛。保留 15 分钟窗口、Spot 和定价标签检查。
    pub fn online_with_basis_min_periods(s: Setup<'_>, min_periods: u8) -> Result<Self> {
        Self::online_with_inputs(s, Some(min_periods), None, None)
    }
    /// 两段 u16 系数仅复原 SIP 训练时的输入。100 ms、16 ms 定价始终从空矩阵开始。
    pub fn online_with_inputs(
        s: Setup<'_>,
        min_periods: Option<u8>,
        spot_min_periods: Option<u8>,
        sip_base: Option<Baseline>,
    ) -> Result<Self> {
        let min_periods = min_periods.unwrap_or(basis::DEFAULT_MIN_PERIODS);
        let spot_min = spot_min_periods.unwrap_or(basis::DEFAULT_MIN_PERIODS);
        ensure!(
            (1..=15).contains(&min_periods) && (1..=15).contains(&spot_min),
            "basis_min_periods and spot_min_periods must be in 1..=15"
        );
        if let Some(b) = &sip_base {
            b.check(s.day, s.asset, s.peers)?;
        }
        let mut p = Self::new(s, None, None)?;
        p.base = sip_base;
        if let Some(spot) = &mut p.spot {
            spot.bars = Minutes::new(spot_min);
        }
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
    pub fn has_sip_baseline(&self) -> bool {
        self.base.is_some()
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
            anchor: None,
            legs: [s.bitget.then(Leg::new), s.gate.then(Leg::new)],
            spot: s.spot_scale.map(|scale| SpotState {
                scale,
                book: None,
                bars: Minutes::default(),
            }),
            history: History::new(2048),
            discovery: None,
            day_us: day,
            asset_name: s.asset.to_owned(),
            bybit: None,
            shared: None,
        })
    }
    /// 可选的美股模型在第一笔行情前绑定。缺少历史外盘仍可训练实时对冲模型。
    pub fn enable_discovery(
        &mut self,
        open_us: Option<i64>,
        release: Option<&crate::discovery::Release>,
    ) -> Result<()> {
        ensure!(
            self.prev.is_none() && self.discovery.is_none(),
            "discovery already bound or pricing active"
        );
        ensure!(
            open_us.is_none_or(|o| matches!(
                o.checked_sub(self.day_us),
                Some(48_600_000_000 | 52_200_000_000)
            )),
            "invalid US session"
        );
        if let Some(r) = release {
            ensure!(
                crate::midnight(&r.day)? == self.day_us,
                "discovery date mismatch"
            );
            r.validate(&r.day)?;
        }
        self.discovery = Some(Box::new(crate::discovery::Engine::new(
            self.legs.each_ref().map(Option::is_some),
            &self.asset_name,
            open_us,
            release,
        )?));
        Ok(())
    }
    pub fn enable_shared(&mut self, bybit: bool) -> Result<()> {
        ensure!(
            self.prev.is_none() && self.shared.is_none(),
            "shared pricing already active"
        );
        self.shared = Some(Box::new(crate::shared::Pool::new()));
        if bybit {
            self.bybit = Some(Box::new(crate::shared::ReferenceBook::new(
                self.basis_min_periods(),
            )));
        }
        Ok(())
    }
    pub fn shared_stats(&self) -> Option<crate::shared::Stats> {
        self.shared.as_ref().map(|s| s.stats)
    }
    pub fn has_leg(&self, v: Venue) -> bool {
        self.legs.get(v as usize).is_some_and(Option::is_some)
    }
    pub fn has_bybit(&self) -> bool {
        self.bybit.is_some()
    }
    pub fn reset_bybit(&mut self) {
        if let Some(b) = &mut self.bybit {
            **b = crate::shared::ReferenceBook::new(b.bars.min_periods());
            if let Some(s) = &mut self.shared {
                s.reset(4);
            }
        }
    }
    pub fn bybit_quote(&mut self, now: i64, q: Top) -> bool {
        let Some(b) = &mut self.bybit else {
            return false;
        };
        if !q.valid()
            || !q.fresh(now, MAX_AGE)
            || b.top.is_some_and(|old| old.source_us > q.source_us)
        {
            return false;
        }
        b.top = Some(q);
        true
    }
    pub fn bybit_trade(&mut self, now: i64, t: i64, price: f64, qty: f64) -> bool {
        let Some(b) = &mut self.bybit else {
            return false;
        };
        if t <= 0
            || t > now
            || now - t > MAX_AGE
            || !price.is_finite()
            || !qty.is_finite()
            || price <= 0.
            || qty <= 0.
        {
            return false;
        }
        b.bars.trade(t, price, qty);
        true
    }
    pub fn discovery_stats(&self) -> Option<crate::discovery::Stats> {
        self.discovery.as_ref().map(|d| d.stats())
    }
    pub fn bitget_micro_enabled(&self) -> bool {
        self.discovery.is_some() && self.legs[Venue::Bitget as usize].is_some()
    }
    pub fn reset_leg(&mut self, v: Venue) {
        if let Some(s) = &mut self.shared {
            s.reset(v as usize + 1);
        }
        if let Some(d) = self.discovery.as_mut() {
            d.reset_leg(v)
        }
        if v == Venue::Spot {
            if let Some(s) = &mut self.spot {
                for leg in self.legs.iter_mut().flatten() {
                    leg.overlay.reset();
                }
                s.book = None;
                s.bars.reset();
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
        self.reset_bybit();
        if let Some(s) = &mut self.shared {
            s.reset(0);
        }
        if let Some(d) = self.discovery.as_mut() {
            d.reset_bn()
        }
        self.history.clear();
        self.prev = None;
        self.anchor = None;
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
        if let Some(d) = self.discovery.as_mut() {
            d.expire(now)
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
        self.public_trade(Some(v), now, source, 0, price, qty)
    }
    /// None 是 Binance 永续，正数为主动买。无方向成交仍排除被动调量。
    pub fn public_trade(
        &mut self,
        venue: Option<Venue>,
        now: i64,
        source: i64,
        side: i8,
        price: f64,
        qty: f64,
    ) -> bool {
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
        if !matches!(side, -1..=1) {
            return false;
        }
        if let Some(d) = self.discovery.as_mut() {
            d.trade(venue, source, side, price, qty)
        }
        let Some(v) = venue else { return true };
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
    pub fn quote(&mut self, v: Venue, now: i64, q: Top) -> bool {
        self.quote_local(v, now, q, None)
    }
    pub fn quote_local(
        &mut self,
        v: Venue,
        now: i64,
        mut q: Top,
        local: Option<[f32; 12]>,
    ) -> bool {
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
                self.reset_leg(v);
                return false;
            }
            if now < self.stop {
                for w in &mut l.windows {
                    w.confirm(l.book, q, now);
                }
            }
            if let Some(d) = self.discovery.as_mut() {
                d.quote(v, now, self.stop, q, local)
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
        self.anchor = None;
        self.history.push(now, Some(bn));
        self.prev = Some(bn);
        true
    }
    /// Binance 合约 BBO 通过序号检查后立即调用。源时间严格越过标签终点才学习。
    pub fn binance(
        &mut self,
        now: i64,
        bn: Top,
        inputs: Result<Inputs, &'static str>,
        us: Option<&UsMarket>,
    ) -> Option<Price> {
        if !bn.valid()
            || bn.source_us > now
            || self.prev.is_some_and(|q| q.source_us > bn.source_us)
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
        let a = Anchor {
            at: now,
            status,
            inputs: inputs.ok(),
            main: fair_price_100ms,
            guard: fair_price_16ms,
            baseline,
        };
        self.anchor = Some(a);
        if let Some(d) = self.discovery.as_mut() {
            d.binance(now, bn)
        }
        let origin = self
            .prev
            .is_none_or(|q| q.source_us / 1000 != bn.source_us / 1000);
        let p = self.project(now, bn, a, us, origin);
        self.history.push(now, bn.fresh(now, MAX_AGE).then_some(bn));
        self.prev = Some(bn);
        Some(p)
    }
    /// 复用可见的中心预测。行情年龄按原撮合时刻，预测有效期按原决策时刻。
    pub fn reprice(&mut self, now: i64, us: Option<&UsMarket>) -> Option<Price> {
        let bn = self.prev?;
        let mut a = self.anchor?;
        if now < a.at {
            return None;
        }
        if now >= self.stop || !bn.fresh(now, MAX_AGE) {
            a.status = if now >= self.stop {
                "outside_session"
            } else {
                "stale_bn"
            };
            a.main = None;
            a.guard = None;
            // 卫星所到价不会延长 Binance 盘口寿命。失效的 u16 基准也不能驱动 SIP。
            a.baseline = None;
        } else {
            if a.main.is_some_and(|d| now - a.at >= d.horizon_ms * 1000) {
                a.status = "expired_prediction";
                a.main = None;
            }
            if a.guard.is_some_and(|d| now - a.at >= d.horizon_ms * 1000) {
                a.guard = None;
            }
        }
        Some(self.project(now, bn, a, us, false))
    }
    fn project(
        &mut self,
        now: i64,
        bn: Top,
        a: Anchor,
        us: Option<&UsMarket>,
        origin: bool,
    ) -> Price {
        let fair_price_100ms = a.main;
        let spot = self.spot.as_mut().map(|s| {
            s.bars.anchor(bn);
            basis::spot(now, bn, s.book, &mut s.bars)
        });
        let mut price = Price {
            decision_us: now,
            bn,
            status: a.status,
            inputs: a.inputs,
            fair_price_100ms,
            fair_price_16ms: a.guard,
            baseline: a.baseline,
            spot,
            us: us.and_then(|u| u.features(self.asset, now, bn, &self.history)),
            bitget: None,
            gate: None,
            shared: None,
            discovery: None,
        };
        price.bitget = self.legs[0]
            .as_mut()
            .map(|l| l.price(0, &price, self.stop, us, self.asset, origin));
        price.gate = self.legs[1]
            .as_mut()
            .map(|l| l.price(1, &price, self.stop, us, self.asset, origin));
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
                        // Spot 已作为共同价格的一路，不能再把同一偏离叠加到每条腿。
                        spot.filter(|_| self.shared.is_none())
                            .and_then(|s| s.residual_bp),
                        [r.us_buy, r.us_sell],
                    )
                });
                r.decision_fair = l.overlay.tick(now, bn, self.prev, c, origin);
            }
        }
        price.discovery = self
            .discovery
            .as_mut()
            .map(|d| d.project(&price, self.stop));
        if let Some(model) = &mut self.shared {
            let spot = self.spot.as_ref().and_then(|s| s.book);
            let bybit = self.bybit.as_mut().and_then(|b| b.current(now, bn));
            price.shared = model.project(&price, spot, bybit, self.stop);
            if let Some(s) = price.shared {
                // 保留 RX 的独立短期预测和真实 bid/ask。只移动建仓与反向定价的共同原点。
                if let Some(snapshot) = &mut price.discovery {
                    snapshot.shared_bp = s.adjustment_bp;
                }
                let adjustment = bn.mid() * s.adjustment_bp * 1e-4;
                for leg in [&mut price.bitget, &mut price.gate].into_iter().flatten() {
                    if let Some(f) = leg.fair_price.as_mut() {
                        *f += adjustment;
                    }
                    if let Some(refs) = leg.decision_fair.as_mut() {
                        for r in refs {
                            r.fair += adjustment;
                        }
                    }
                }
            }
        }
        price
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
            discovery: self.discovery_stats(),
            shared: self.shared_stats(),
        }
    }
}
