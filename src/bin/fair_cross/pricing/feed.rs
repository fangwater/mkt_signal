//! IPC 与文件走同一条路径。先按进程检查连续性，再按资产过滤。
use super::super::audit::{Drivers, Journal, Model, Snapshot};
use crate::{
    mkt_us_sip::msg as sip,
    tf_mkt::{factors::Book, msg::*, symbols::SymbolTable},
};
use anyhow::{ensure, Context, Result};
use fair_cross::decision::{Probe, Review, Test};
use fair_cross::{cross_section::UsMarket, Inputs, Price, Pricing, Top, Venue, DAY_US, MAX_AGE};
use iceoryx2::port::port_identifiers::UniquePublisherId;
use serde::Serialize;
use std::{collections::BTreeMap, io::Write};

#[derive(Default, Copy, Clone)]
struct Cursor {
    quote: Option<(i64, i64)>,
    trade: Option<i64>,
}
impl Cursor {
    fn accept(&mut self, m: &TfMsg, t: i64) -> bool {
        if m.kind == KIND_TRADE {
            // Binance 合约逐笔序号递增。Gate、Bitget 和 Spot 的一帧可含倒序成交，
            // 上游已按帧入口水位去重，这里只跟踪是否收到过有效成交。
            if m.venue == 0 && self.trade.is_some_and(|id| m.update_id <= id) {
                return false;
            }
            self.trade = Some(m.update_id);
        } else {
            if self
                .quote
                .is_some_and(|(id, source)| m.update_id <= id || t < source)
            {
                return false;
            }
            self.quote = Some((m.update_id, t));
        }
        true
    }
}

/// 只复核同伴有效性，不重算发布端的因子。每个同伴须有完整的 8 次变化。
struct Watch {
    cursor: Cursor,
    times: [i64; 64],
    len: usize,
    warm: bool,
}
impl Watch {
    fn new() -> Self {
        Self {
            cursor: Cursor::default(),
            times: [0; 64],
            len: 0,
            warm: false,
        }
    }
    fn latest(&self) -> Option<i64> {
        self.len.checked_sub(1).map(|i| self.times[i % 64])
    }
    fn update(&mut self, ms: i64, warm: bool) {
        if self.latest() != Some(ms) {
            self.times[self.len % 64] = ms;
            self.len += 1;
        }
        self.warm = warm;
    }
    fn valid_at(&self, t: i64) -> bool {
        let mut i = self.len;
        while i >= 9 && self.len - i <= 55 {
            if self.times[(i - 1) % 64] < t {
                return t - self.times[(i - 9) % 64] <= 5000;
            }
            i -= 1;
        }
        false
    }
}
#[derive(Clone, Copy, Debug, Serialize)]
struct Coverage {
    required: usize,
    observed: u64,
    active: u64,
    trade_seen: bool,
    updates: usize,
}
#[derive(Clone, Copy)]
struct BinanceInput {
    visible_us: i64,
    seq: u64,
    mask: u32,
    coverage: Coverage,
    inputs: Result<Inputs, &'static str>,
}
// 每个目标只累计整数。一个起点覆盖两所四侧也只记一次，退出时才序列化。
#[derive(Default, Serialize)]
struct InputCounts {
    bybit_quotes: u64,
    bybit_trades: u64,
    bybit_invalid: u64,
    spot_quotes: u64,
    spot_trades: u64,
    spot_residual: u64,
    spot_calibrated: u64,
    spot_nonzero: u64,
    sip_active: u64,
    sip_calibrated: u64,
    sip_nonzero: u64,
}
impl InputCounts {
    fn record(&mut self, p: &Price) {
        self.spot_residual += u64::from(p.spot.is_some_and(|s| s.residual_bp.is_some()));
        let (mut active, mut ready, mut nonzero) = (0u8, 0u8, 0u8);
        for leg in [p.bitget.as_ref(), p.gate.as_ref()].into_iter().flatten() {
            if let Some(pair) = &leg.decision_fair {
                for r in pair {
                    active |= r.sources;
                    if r.weights.is_some() {
                        ready |= r.sources;
                        nonzero |= u8::from(r.spot_bp != 0.) | (u8::from(r.us_bp != 0.) << 1);
                    }
                }
            }
        }
        self.spot_calibrated += u64::from(ready & 1 != 0);
        self.spot_nonzero += u64::from(nonzero & 1 != 0);
        self.sip_active += u64::from(active & 2 != 0);
        self.sip_calibrated += u64::from(ready & 2 != 0);
        self.sip_nonzero += u64::from(nonzero & 2 != 0);
    }
}
pub(super) struct Target {
    inputs: InputCounts,
    pricing: Pricing,
    bitget_book: Option<Box<Book>>,
    anchor: Option<BinanceInput>,
    spot: Option<[u8; 16]>,
    cursor: [Cursor; 4],
    decisions: u64,
    eligible: u64,
    probes: [[Probe; 2]; 2],
    last: [[Option<Drivers>; 2]; 2],
}
impl Target {
    pub(super) fn has_sip_baseline(&self) -> bool {
        self.pricing.has_sip_baseline()
    }
    pub fn new(pricing: Pricing, spot: Option<[u8; 16]>) -> Self {
        Self {
            bitget_book: pricing.bitget_micro_enabled().then(Box::default),
            pricing,
            inputs: InputCounts::default(),
            spot,
            anchor: None,
            cursor: Default::default(),
            decisions: 0,
            eligible: 0,
            probes: Default::default(),
            last: Default::default(),
        }
    }
    fn reset(&mut self, venue: Venue) {
        self.cursor[venue as usize] = Default::default();
        self.pricing.reset_leg(venue);
        if venue == Venue::Bitget {
            if let Some(b) = &mut self.bitget_book {
                **b = Book::default();
            }
        }
        if let Some(pair) = self.probes.get_mut(venue as usize) {
            for probe in pair {
                probe.invalidate();
            }
        }
    }
}
#[derive(Default, Serialize)]
struct Stream {
    same_ms: u64,
    seq: Option<u64>,
    messages: u64,
    gaps: u64,
    invalid: u64,
    resets: u64,
}
#[derive(Clone, Copy, Debug, Serialize)]
struct Origin {
    run: u64,
    revision: u32,
    symbol: [u8; 16],
    coefficients: [f64; 14],
    terms_bp: [f64; 14],
}
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Row {
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<Origin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub online_terms_bp: Option<[f64; 14]>,
    pub asset: u16,
    pub visible_us: i64,
    /// 触发源与本进程内的定价序号。两个 IPC 流的原始序号相互独立。
    pub close: &'static str,
    pub seq: u64,
    pub trigger_seq: u64,
    pub trigger_source_us: i64,
    pub bn_seq: u64,
    pub bn_visible_us: i64,
    pub recv_us: i64,
    pub publish_us: i64,
    mask: u32,
    coverage: Coverage,
    pub price: Price,
}
pub(super) fn emit(writer: &mut impl Write, row: &Row) -> Result<()> {
    serde_json::to_writer(&mut *writer, row)?;
    writeln!(writer)?;
    Ok(())
}

impl Row {
    pub fn signal_terms(&self) -> Option<[f64; 14]> {
        self.online_terms_bp
            .or_else(|| self.origin.map(|r| r.terms_bp))
    }
}
#[derive(Clone, Copy)]
pub enum PublicFlow {
    Level(usize, Top),
    Print(usize, i64, i8, f64, f64),
    Reset,
}
pub struct Engine {
    flow: Option<PublicFlow>,
    pub fifo_generation: u64,
    publishers: [Option<UniquePublisherId>; 3],
    pub day: i64,
    now: i64,
    table: SymbolTable,
    pub peers: Vec<Vec<(usize, f64)>>,
    watch: Vec<Watch>,
    targets: Vec<Option<Target>>,
    ids: Vec<usize>,
    streams: [Stream; 3],
    pub us: Option<UsMarket>,
    journal: Option<Journal>,
}
impl Engine {
    /// 全部在线标的从同一个定价配置构建。仅在冷端写入本次试跑回执。
    pub fn basis_min_periods(&self) -> Option<u8> {
        self.targets
            .iter()
            .flatten()
            .next()
            .map(|t| t.pricing.basis_min_periods())
    }
    pub(super) fn new(
        day: i64,
        table: SymbolTable,
        peers: Vec<Vec<(usize, f64)>>,
        targets: Vec<Option<Target>>,
        us: Option<UsMarket>,
    ) -> Self {
        let ids: Vec<usize> = targets
            .iter()
            .enumerate()
            .filter_map(|(i, t)| t.is_some().then_some(i))
            .collect();
        let watch = (0..targets.len()).map(|_| Watch::new()).collect();
        Self {
            publishers: [None; 3],
            day,
            now: day,
            table,
            peers,
            watch,
            targets,
            ids,
            streams: Default::default(),
            flow: None,
            fifo_generation: 0,
            journal: None,
            us,
        }
    }
    /// 一次性验证策略和行情表共享同一份合约顺序，在线启动不能借用盘前先验或回放价格。
    pub fn online_asset(&self, i: usize) -> Option<&str> {
        let target = self.targets.get(i)?.as_ref()?;
        target
            .pricing
            .is_online()
            .then(|| self.table.assets[i].bn.as_str())
    }
    pub fn has_leg(&self, i: usize, venue: Venue) -> bool {
        self.targets
            .get(i)
            .and_then(Option::as_ref)
            .is_some_and(|t| t.pricing.has_leg(venue))
    }
    pub fn with_audit(mut self, config: super::AuditConfig) -> Result<Self> {
        if let Some((path, id)) = config {
            let names = self.table.assets.iter().map(|a| a.asset.clone()).collect();
            self.journal = Some(Journal::start(path, id, names, "price_probe")?);
        }
        Ok(self)
    }
    pub fn finish_audit(self) -> Result<()> {
        if let Some(log) = self.journal {
            log.finish()?
        }
        Ok(())
    }
    // 只在动作发生时复制同一决策点的因子与价差。绝不从写线程回读最新行情。
    fn record(&mut self, r: &Row) -> Result<()> {
        let Some(j) = &mut self.journal else {
            return Ok(());
        };
        let t = self.targets[r.asset as usize]
            .as_mut()
            .context("audit target missing")?;
        let p = &r.price;
        for (v, leg) in [p.bitget.as_ref(), p.gate.as_ref()].into_iter().enumerate() {
            let Some(l) = leg else { continue };
            for (i, side) in [1i8, -1].into_iter().enumerate() {
                let ref_price = l.decision_fair.map(|pair| pair[i]);
                let fair = ref_price.map(|a| a.fair).or(l.fair_price);
                let test = fair.zip(l.quote).map(|(fair, q)| {
                    if side == 1 {
                        Test::evaluate(side, fair, q.bid, q.ask, p.bn.ask)
                    } else {
                        Test::evaluate(side, fair, q.ask, q.bid, p.bn.bid)
                    }
                });
                let level = l.quote.map_or((0., 0), |q| {
                    (if side == 1 { q.bid_size } else { q.ask_size }, q.source_us)
                });
                let review = Review {
                    run: j.id.run,
                    revision: j.id.revision,
                    asset: r.asset,
                    venue: v as u8,
                    side,
                    now: p.decision_us,
                    quote_seq: r.seq,
                    test,
                    level,
                };
                let previous_drivers = t.last[v][i];
                let action = t.probes[v][i].review(review, &mut j.seq, j.id.policy);
                t.last[v][i] = if t.probes[v][i].active() {
                    r.origin.zip(l.basis_bp).map(|(origin, basis_bp)| Drivers {
                        mid: p.bn.mid(),
                        shared_bp: p.shared.map_or(0., |s| s.adjustment_bp),
                        terms_bp: origin.terms_bp,
                        basis_bp,
                        spot_bp: ref_price.map_or(0., |a| a.spot_bp),
                        us_bp: ref_price.map_or(0., |a| a.us_bp),
                    })
                } else {
                    None
                };
                if let Some(evidence) = action {
                    let model = Model {
                        previous_drivers,
                        discovery: p.discovery,
                        shared: p.shared,
                        status: l.status,
                        bn: p.bn,
                        local: l.quote,
                        inputs: p.inputs,
                        prediction: p.fair_price_100ms,
                        coefficients: r.origin.map(|o| o.coefficients),
                        terms_bp: r.origin.map(|o| o.terms_bp),
                        basis_bp: l.basis_bp,
                        base_fair: l.fair_price,
                        spot: p.spot,
                        us: p.us,
                        us_model: if side == 1 { l.us_buy } else { l.us_sell },
                        decision_fair: ref_price,
                    };
                    j.publish(Snapshot {
                        evidence,
                        model: Some(model),
                        paper: None,
                    })?;
                }
            }
        }
        Ok(())
    }
    /// 冷端汇总。配置、收到了行情、完成拟合、对决策价有贡献分别检查。
    pub fn optional_pricing(&self) -> serde_json::Value {
        let targets: BTreeMap<_, _> = self
            .ids
            .iter()
            .filter_map(|&id| {
                let t = self.targets[id].as_ref()?;
                (t.spot.is_some() || t.has_sip_baseline() || t.pricing.has_bybit())
                    .then_some((&self.table.assets[id].asset, &t.inputs))
            })
            .collect();
        let spot_targets = self
            .targets
            .iter()
            .flatten()
            .filter(|t| t.spot.is_some())
            .count();
        let bybit_targets = self
            .targets
            .iter()
            .flatten()
            .filter(|t| t.pricing.has_bybit())
            .count();
        let discovery: BTreeMap<_, _> = self
            .ids
            .iter()
            .filter_map(|&id| {
                let t = self.targets[id].as_ref()?;
                let d = t.pricing.discovery_stats()?;
                // 只读定价入口保留分侧误差。限时运行的回执只记录覆盖与校验次数。
                let pairs = d.pairs.map(|s| s.map(|p| serde_json::json!({
                    "calibrated":p.calibrated,"historical_samples":p.historical_samples,
                    "minutes":p.minutes,"probabilities":p.probabilities,
                    "rx":p.rx.map(|h| serde_json::json!({"ms":h.horizon_ms,
                    "starts":h.counts.started, "closed":h.counts.closed, "overflow":h.counts.overflow,
                    "scored":h.by_rotation.map(|x|x[0].n), "qualified":h.qualified}))
                })));
                Some((&self.table.assets[id].asset,serde_json::json!({
                    "rotations":d.rotations,"late_prints":d.late_prints,
                    "bitget_micro":d.bitget_micro.map(|a|a.map(|(c,s)|[c.closed,s.n])), "pairs":pairs
                })))
            })
            .collect();
        let shared: BTreeMap<_, _> = self
            .ids
            .iter()
            .filter_map(|&i| {
                let stats = self.targets[i].as_ref()?.pricing.shared_stats()?;
                Some((&self.table.assets[i].asset, stats))
            })
            .collect();
        serde_json::json!({"bybit_targets":bybit_targets,"shared_price":shared,"sources":fair_cross::shared::SOURCES,"discovery":discovery,"spot_targets":spot_targets,"sip_loaded":self.us.is_some(),
                "sip_messages":self.streams[2].messages,"targets":targets})
    }
    pub fn summary(&self, mut w: impl Write, lost: u64) -> Result<()> {
        for &id in &self.ids {
            if let Some(t) = &self.targets[id] {
                let a = &self.table.assets[id];
                let out = serde_json::json!({"summary":a.asset,"asset":id,"peers":a.peers,"decisions":t.decisions,
                    "online":t.pricing.is_online(),"basis_min_periods":t.pricing.basis_min_periods(),"eligible":t.eligible,"models":t.pricing.stats(),
                    "streams":{"bn":self.streams[0],"cross":self.streams[1],"sip":self.streams[2]},
                    "output_lost":lost,"us_loaded":self.us.is_some(),"optional_pricing":t.inputs});
                writeln!(w, "{out}")?;
            }
        }
        Ok(())
    }
    pub fn clock(&mut self, now: i64) -> Result<()> {
        ensure!(
            self.now <= now && now < self.day + DAY_US,
            "clock reversed or day changed"
        );
        self.now = now;
        Ok(())
    }
    pub fn timer(&mut self, now: i64) -> Result<()> {
        self.clock(now)?;
        for &id in &self.ids {
            if let Some(t) = &mut self.targets[id] {
                t.pricing.expire(now);
            }
        }
        Ok(())
    }
    fn reset(&mut self, stream: usize) {
        self.streams[stream].resets += 1;
        if stream < 2 {
            self.fifo_generation = self.fifo_generation.wrapping_add(1);
        }
        if stream == 2 {
            for target in self.targets.iter_mut().flatten() {
                target.pricing.reset_extra_inputs();
            }
            if let Some(us) = &mut self.us {
                us.reset();
            }
            return;
        }
        if stream == 0 {
            self.watch.fill_with(Watch::new);
        }
        for &id in &self.ids {
            if let Some(t) = &mut self.targets[id] {
                if stream == 0 {
                    t.anchor = None;
                    for probe in t.probes.iter_mut().flatten() {
                        probe.invalidate()
                    }
                    t.pricing.reset();
                    if let Some(b) = &mut t.bitget_book {
                        **b = Book::default();
                    }
                    t.cursor = Default::default();
                } else {
                    t.reset(Venue::Bitget);
                    t.reset(Venue::Gate);
                    t.pricing.reset_bybit();
                    t.cursor[3] = Cursor::default();
                }
            }
        }
    }
    pub fn publisher(&mut self, i: usize, key: UniquePublisherId) {
        if self.publishers[i]
            .replace(key)
            .is_some_and(|prev| prev != key)
        {
            self.reset(i);
            self.streams[i].seq = None;
        }
    }
    fn sequence(&mut self, i: usize, seq: u64) {
        let s = &mut self.streams[i];
        s.messages += 1;
        let old = s.seq.replace(seq);
        if old.is_some_and(|prev| prev.checked_add(1) != Some(seq)) {
            s.gaps += 1;
            self.reset(i);
        }
    }
    fn invalid(&mut self, i: usize) {
        self.streams[i].invalid += 1;
        self.reset(i);
    }
    pub fn sip(&mut self, now: i64, m: &sip::UsStockSipMsg) -> Result<()> {
        self.clock(now)?;
        self.sequence(2, m.seq);
        if m.msg_type != sip::UsStockSipMsg::default().msg_type
            || !matches!(m.kind, sip::KIND_QUOTE | sip::KIND_TRADE)
        {
            self.invalid(2);
            return Ok(());
        }
        if m.kind == sip::KIND_TRADE {
            return Ok(());
        }
        let n = m.symbol.iter().position(|&b| b == 0).unwrap_or(16);
        let Ok(s) = std::str::from_utf8(&m.symbol[..n]) else {
            self.invalid(2);
            return Ok(());
        };
        if s.is_empty() || m.symbol[n..].iter().any(|&b| b != 0) {
            self.invalid(2);
            return Ok(());
        }
        let q = Top {
            source_us: m.sip_ns / 1000,
            bid: m.bid,
            ask: m.ask,
            bid_size: m.bid_size,
            ask_size: m.ask_size,
        };
        let ok = m.flags & (sip::FLAG_LOCKED | sip::FLAG_IRREGULAR) == 0
            && q.valid()
            && q.fresh(now, MAX_AGE)
            && q.source_us <= m.recv_us
            && m.recv_us <= now;
        if !ok {
            self.streams[2].invalid += 1;
        }
        if let Some(us) = &mut self.us {
            us.quote(s, now, ok.then_some(q));
        }
        Ok(())
    }
    fn inputs(&self, id: usize, q: Top, m: &TfMsg) -> BinanceInput {
        let w = &self.watch[id];
        let peers = &self.peers[id];
        let mut c = Coverage {
            required: peers.len(),
            observed: 0,
            active: 0,
            trade_seen: w.cursor.trade.is_some(),
            updates: w.len,
        };
        for (j, &(index, _)) in peers.iter().enumerate() {
            let other = &self.watch[index];
            if other.len >= 9 {
                c.observed |= 1 << j;
            }
            if other.valid_at(q.source_us / 1000) {
                c.active |= 1 << j;
            }
        }
        let inputs = if w.len < 33 || !w.warm {
            Err("micro_trend_warmup")
        } else if !c.trade_seen {
            Err("no_public_trade")
        } else if c.observed.count_ones() as usize != c.required {
            Err("missing_peer_feed")
        } else if !peers.is_empty() && c.active == 0 {
            Err("no_valid_peer")
        } else if m.factor_mask & 0xfff != 0xfff
            || (!peers.is_empty() && m.factor_mask & 0x3000 != 0x3000)
        {
            Err("factor_mask")
        } else {
            let mut x = m.factors;
            if peers.is_empty() {
                x[12] = 0.;
                x[13] = 0.;
            }
            Inputs::checked(&x).ok_or("invalid_factors")
        };
        BinanceInput {
            visible_us: self.now,
            seq: m.seq,
            mask: m.factor_mask,
            coverage: c,
            inputs,
        }
    }
    fn bn(&mut self, now: i64, id: usize, q: Top, m: &TfMsg) -> Option<Row> {
        let ms = q.source_us / 1000;
        let warm = m.flags & FLAG_WARM != 0;
        if m.kind == KIND_QUOTE && self.watch[id].warm && !warm {
            self.reset(0);
        }
        let w = &mut self.watch[id];
        if !w.cursor.accept(m, q.source_us) {
            self.invalid(0);
            return None;
        }
        if m.kind == KIND_TRADE {
            if let Some(t) = self.targets[id].as_mut() {
                t.pricing
                    .public_trade(None, now, q.source_us, m.side as i8, q.bid, q.bid_size);
            }
            return None;
        }
        if w.latest()
            .is_some_and(|t| (t == ms) != (m.flags & FLAG_SAME_MS != 0))
        {
            self.invalid(0);
            return None;
        }
        let same = w.latest() == Some(ms);
        w.update(ms, warm);
        self.targets[id].as_ref()?;
        let input = self.inputs(id, q, m);
        let t = self.targets[id].as_mut()?;
        // 撮合时间只控制学习权重。收到有效 BBO 即出分，绝不等下一帧。
        if same {
            self.streams[0].same_ms += 1;
        }
        let price = t.pricing.binance(now, q, input.inputs, self.us.as_ref())?;
        t.anchor = Some(input);
        self.row(id, m, price, if same { "same_ms" } else { "binance" })
    }
    fn row(&mut self, id: usize, m: &TfMsg, price: Price, close: &'static str) -> Option<Row> {
        let t = self.targets[id].as_mut()?;
        let old = t.anchor?;
        t.decisions += 1;
        if price.spot.is_some() || price.us.is_some() {
            t.inputs.record(&price);
        }
        t.eligible += u64::from(price.fair_price_100ms.is_some());
        let origin = self.journal.as_ref().and_then(|j| {
            price.fair_price_100ms?;
            Some(Origin {
                run: j.id.run,
                revision: j.id.revision,
                symbol: symbol_bytes(&self.table.assets[id].bn),
                coefficients: t.pricing.coefficients()?,
                terms_bp: t.pricing.contributions(price.inputs?)?,
            })
        });
        let online_terms_bp = if t.pricing.is_online() && price.fair_price_100ms.is_some() {
            price.inputs.and_then(|x| t.pricing.contributions(x))
        } else {
            None
        };
        Some(Row {
            origin,
            online_terms_bp,
            asset: id as u16,
            visible_us: price.decision_us,
            close,
            seq: self.streams[0].messages + self.streams[1].messages,
            trigger_seq: m.seq,
            trigger_source_us: if m.venue == 1 { m.send_us } else { m.match_us },
            bn_seq: old.seq,
            bn_visible_us: old.visible_us,
            recv_us: m.recv_us,
            publish_us: m.publish_us,
            mask: old.mask,
            coverage: old.coverage,
            price,
        })
    }
    pub fn take_flow(&mut self) -> Option<PublicFlow> {
        self.flow.take()
    }
    pub fn tf(&mut self, now: i64, cross: bool, m: &TfMsg) -> Result<Option<Row>> {
        self.flow = None;
        self.clock(now)?;
        let i = usize::from(cross);
        self.sequence(i, m.seq);
        let id = m.asset as usize;
        let Some(a) = self.table.assets.get(id) else {
            self.invalid(i);
            return Ok(None);
        };
        let matches = |s: &String| symbol_bytes(s) == m.symbol;
        let native = match m.venue {
            0 => matches(&a.bn),
            1 => a.spot.iter().any(matches),
            2 => a.bitget.as_ref().is_some_and(matches),
            3 => a.gate.as_ref().is_some_and(matches),
            4 => a.bybit.as_ref().is_some_and(matches),
            _ => false,
        };
        if !native
            || cross != (m.venue >= 2)
            || m.version != VERSION
            || !matches!(m.kind, KIND_QUOTE | KIND_TRADE)
        {
            self.invalid(i);
            return Ok(None);
        }
        let source = if m.venue == 1 && m.kind == KIND_QUOTE {
            m.send_us
        } else {
            m.match_us
        };
        let q = Top {
            source_us: source,
            bid: m.bid,
            ask: m.ask,
            bid_size: m.bid_size,
            ask_size: m.ask_size,
        };
        let valid = m.flags & FLAG_LATE == 0
            && source > 0
            && source <= m.recv_us
            && m.send_us > 0
            && m.send_us <= m.recv_us
            && m.recv_us <= m.publish_us
            && m.publish_us <= now
            && if m.kind == KIND_QUOTE {
                q.valid() && m.side == 0
            } else {
                q.bid.is_finite()
                    && q.bid > 0.
                    && q.bid_size.is_finite()
                    && q.bid_size > 0.
                    && matches!(m.side, -1 | 1)
            };
        if m.venue == 0 {
            if !valid {
                self.invalid(0);
                return Ok(None);
            }
            let r = self.bn(now, id, q, m);
            if let Some(row) = &r {
                self.record(row)?;
            }
            return Ok(r);
        }
        let Some(t) = self.targets[id].as_mut() else {
            return Ok(None);
        };
        if m.venue == 4 {
            if !t.pricing.has_bybit() {
                return Ok(None);
            }
            let ok = valid
                && t.cursor[3].accept(m, source)
                && if m.kind == KIND_QUOTE {
                    t.pricing.bybit_quote(now, q)
                } else {
                    t.pricing.bybit_trade(now, source, q.bid, q.bid_size)
                };
            t.inputs.bybit_quotes += u64::from(ok && m.kind == KIND_QUOTE);
            t.inputs.bybit_trades += u64::from(ok && m.kind == KIND_TRADE);
            if !ok {
                t.inputs.bybit_invalid += 1;
                t.cursor[3] = Cursor::default();
                t.pricing.reset_bybit();
                self.streams[i].invalid += 1;
            } else if m.kind == KIND_QUOTE && t.anchor.is_some() {
                if let Some(price) = t.pricing.reprice(now, self.us.as_ref()) {
                    let row = self.row(id, m, price, "bybit");
                    if let Some(r) = &row {
                        self.record(r)?;
                    }
                    return Ok(row);
                }
            }
            return Ok(None);
        }
        let v = match m.venue {
            1 if t.spot == Some(m.symbol) => Venue::Spot,
            2 => Venue::Bitget,
            3 => Venue::Gate,
            _ => return Ok(None),
        };
        // 订阅仍保留完整的原生序号。未核准的另一市场不能影响估值、排队或决策。
        if v != Venue::Spot && !t.pricing.has_leg(v) {
            return Ok(None);
        }
        let ok = valid
            && t.cursor[v as usize].accept(m, source)
            && if m.kind == KIND_QUOTE {
                let local = if v == Venue::Bitget {
                    t.bitget_book.as_mut().and_then(|b| {
                        b.on_quote(source / 1000, q.bid, q.bid_size, q.ask, q.ask_size);
                        if b.is_warm() && t.cursor[0].trade.is_some() {
                            b.local()
                        } else {
                            None
                        }
                    })
                } else {
                    None
                };
                t.pricing.quote_local(v, now, q, local)
            } else {
                if v == Venue::Bitget {
                    if let Some(b) = &mut t.bitget_book {
                        b.on_trade(source / 1000, f64::from(m.side) * q.bid_size)
                    }
                }
                t.pricing
                    .public_trade(Some(v), now, source, m.side as i8, q.bid, q.bid_size)
            };
        if v != Venue::Spot {
            self.flow = Some(if !ok {
                PublicFlow::Reset
            } else if m.kind == KIND_QUOTE {
                PublicFlow::Level(v as usize, q)
            } else {
                PublicFlow::Print(v as usize, source, m.side as i8, q.bid, q.bid_size)
            });
        }
        if ok && v == Venue::Spot {
            t.inputs.spot_quotes += u64::from(m.kind == KIND_QUOTE);
            t.inputs.spot_trades += u64::from(m.kind == KIND_TRADE);
        }
        if ok && self.journal.is_some() && m.kind == KIND_QUOTE && v != Venue::Spot {
            let pair = &mut t.probes[v as usize];
            pair[0].level(q.bid, q.bid_size, source);
            pair[1].level(q.ask, q.ask_size, source);
        }
        if !ok {
            self.streams[i].invalid += 1;
            t.reset(v);
        }
        if ok && m.kind == KIND_QUOTE && t.anchor.is_some() {
            let Some(price) = t.pricing.reprice(now, self.us.as_ref()) else {
                return Ok(None);
            };
            let trigger = match v {
                Venue::Bitget => "bitget",
                Venue::Gate => "gate",
                Venue::Spot => "spot",
            };
            let row = self.row(id, m, price, trigger);
            if let Some(r) = &row {
                self.record(r)?;
            }
            return Ok(row);
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fair_cross::{midnight, Setup};
    use serde_json::json;

    fn engine() -> Engine {
        let table: SymbolTable = serde_json::from_value(json!({"generated_ms":1,"assets":[
            {"asset":"AAPL","bn":"AAPLUSDT","gate":"AAPL_USDT","gate_size":0.01,
                "peers":[["AMD",1],["AMZN",1],["AVGO",1],["QQQ",1],["SPY",1]]},
            {"asset":"AMD","bn":"AMDUSDT"},{"asset":"AMZN","bn":"AMZNUSDT"},
            {"asset":"AVGO","bn":"AVGOUSDT"},{"asset":"QQQ","bn":"QQQUSDT"},
            {"asset":"SPY","bn":"SPYUSDT"}]}))
        .unwrap();
        let day = "2026-09-30";
        let p = Pricing::new(
            Setup {
                day,
                asset_id: 0,
                asset: "AAPL",
                instrument: "AAPLUSDT",
                peers: &table.assets[0].peers.iter().cloned().collect(),
                bitget: false,
                gate: true,
                spot_scale: None,
                replay: true,
            },
            None,
            None,
        )
        .unwrap();
        let mut targets: Vec<_> = (0..6).map(|_| None).collect();
        targets[0] = Some(Target::new(p, None));
        let peers = table.peers().unwrap();
        Engine::new(midnight(day).unwrap(), table, peers, targets, None)
    }
    fn msg(e: &Engine, id: usize, n: i64) -> TfMsg {
        let ts = e.day + 1000 * n;
        TfMsg {
            seq: e.streams[0].messages,
            kind: KIND_QUOTE,
            flags: FLAG_WARM,
            version: VERSION,
            symbol: symbol_bytes(&e.table.assets[id].bn),
            asset: id as u16,
            venue: 0,
            match_us: ts,
            send_us: ts,
            recv_us: ts,
            publish_us: ts,
            update_id: n * 2,
            side: 0,
            bid: 1.,
            ask: 2.,
            bid_size: 1.,
            ask_size: 2.,
            factor_mask: 0x3fff,
            factors: [0.; 24],
        }
    }
    fn send(e: &mut Engine, m: TfMsg) -> Option<Row> {
        e.tf(m.recv_us, false, &m).unwrap()
    }
    #[test]
    fn coverage_not_inferred_from_mask_and_trade_does_not_reset_book() {
        let mut e = engine();
        for i in 1..=33 {
            for j in [1, 0] {
                let m = msg(&e, j, i);
                send(&mut e, m);
            }
        }
        let mut trade = msg(&e, 0, 34);
        trade.kind = KIND_TRADE;
        trade.flags = 0;
        trade.side = 1;
        send(&mut e, trade);
        assert_eq!(e.streams[0].resets, 0);
        // 成交在 34 ms 已送达，35 ms 的即时价格必须读取到它。
        let m = msg(&e, 0, 35);
        let r = send(&mut e, m).unwrap();
        assert!(r.coverage.trade_seen);
        assert_eq!(r.price.status, "missing_peer_feed");
        let m = msg(&e, 0, 36);
        let r = send(&mut e, m).unwrap();
        assert_eq!(r.coverage.observed, 1);
        assert_eq!(r.mask, 0x3fff);
        assert_eq!(r.price.status, "missing_peer_feed");
        for i in 37..=45 {
            for j in 2..=5 {
                let m = msg(&e, j, i);
                send(&mut e, m);
            }
        }
        let m = msg(&e, 0, 46);
        send(&mut e, m);
        let m = msg(&e, 0, 47);
        let r = send(&mut e, m).unwrap();
        assert_eq!(r.coverage.active, 31);
        assert_eq!(r.price.status, "missing_prior");
        assert!(r.price.inputs.is_some());
        let m = msg(&e, 0, 5200);
        send(&mut e, m);
        let m = msg(&e, 0, 5201);
        let r = send(&mut e, m).unwrap();
        assert_eq!(r.price.status, "no_valid_peer");
    }
    #[test]
    fn every_valid_bbo_triggers_at_read_including_same_ms() {
        let mut e = engine();
        let mut m = msg(&e, 0, 10);
        let first = send(&mut e, m).unwrap();
        assert_eq!(first.price.decision_us, m.recv_us);
        assert_eq!(first.close, "binance");
        for lag in [300, 2000] {
            m.flags |= FLAG_SAME_MS;
            m.bid += 0.1;
            m.update_id += 1;
            m.seq += 1;
            m.recv_us = m.match_us + lag;
            m.publish_us = m.recv_us;
            let r = send(&mut e, m).unwrap();
            assert_eq!(r.price.bn.bid, m.bid);
            assert_eq!(r.price.decision_us, m.recv_us);
            assert_eq!(r.close, "same_ms");
            assert!(r.seq > first.seq);
        }
        assert_eq!(first.price.bn.bid, 1.);
        assert_eq!(e.streams[0].same_ms, 2);
        assert_eq!(e.targets[0].as_ref().unwrap().decisions, 3);
        // 重复更新号绝不能触发。
        m.seq += 1;
        assert!(send(&mut e, m).is_none());
        assert_eq!(e.streams[0].invalid, 1);
    }
    #[test]
    fn gate_bbo_immediately_reprices_without_a_new_binance_sample() {
        let mut e = engine();
        let b = msg(&e, 0, 10);
        let first = send(&mut e, b).unwrap();
        let mut m = msg(&e, 0, 11);
        m.venue = 3;
        m.symbol = symbol_bytes("AAPL_USDT");
        m.seq = 0;
        for j in 0..2 {
            m.bid += 0.1;
            m.update_id += 1;
            m.recv_us += 13;
            m.publish_us = m.recv_us;
            let r = e.tf(m.recv_us, true, &m).unwrap().unwrap();
            assert_eq!(r.price.decision_us, m.recv_us);
            assert_eq!(r.close, "gate");
            assert_eq!(r.price.gate.unwrap().quote.unwrap().bid, m.bid);
            assert_eq!(r.bn_visible_us, first.visible_us);
            assert_eq!(r.bn_seq, first.bn_seq);
            assert_eq!(r.trigger_seq, j);
            assert!(r.seq > first.seq);
            m.seq += 1;
        }
        m.kind = KIND_TRADE;
        m.side = 1;
        assert!(e.tf(m.recv_us, true, &m).unwrap().is_none());
        assert!(matches!(e.take_flow(), Some(PublicFlow::Print(..))));
    }
    #[test]
    fn sequence_gap_on_peer_discards_old_origin_and_warm_state() {
        let mut e = engine();
        let m = msg(&e, 0, 10);
        send(&mut e, m);
        let mut m = msg(&e, 1, 11);
        m.seq += 1;
        send(&mut e, m);
        assert_eq!(e.streams[0].gaps, 1);
        assert_eq!(e.watch[0].len, 0);
        assert!(e.targets[0].as_ref().unwrap().anchor.is_none());
        let mut corrupt = msg(&e, 0, 12);
        corrupt.symbol = symbol_bytes("OTHER");
        corrupt.seq += 1;
        send(&mut e, corrupt);
        assert_eq!(e.streams[0].invalid, 1);
        assert!(e.clock(e.day).is_err());
    }
    #[test]
    fn gate_native_id_is_not_restricted_to_unit_steps() {
        let mut e = engine();
        for seq in 0..2 {
            let mut m = msg(&e, 0, 10 + seq * 9);
            m.venue = 3;
            m.symbol = symbol_bytes("AAPL_USDT");
            m.seq = seq as u64;
            e.tf(m.recv_us, true, &m).unwrap();
        }
        assert_eq!(e.streams[1].invalid, 0);
        let m = msg(&e, 0, 20);
        let r = send(&mut e, m).unwrap();
        assert!(r.price.bitget.is_none());
        assert_eq!(
            r.price.gate.unwrap().quote.unwrap().source_us,
            e.day + 19_000
        );
        assert_eq!(r.price.decision_us, m.recv_us);
    }
}
