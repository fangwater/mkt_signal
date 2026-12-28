//! 报、改、撤共用同一套判定和证据。只写决策，不代表交易所已执行。
use crate::queue::QueueL1;
use serde::Serialize;

// 与 fair_cross 的单周期演练保持同一套费率、比较顺序和严格不等式。
pub const MAKER_BP: f64 = -0.5;
pub const BUFFER_BP: f64 = 0.4;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Action {
    Place = 1,
    Amend = 2,
    Cancel = 3,
    Invalidate = 4,
    /// 放弃追价，保留当前生效订单。没有交易请求。
    Retain = 5,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Role {
    Entry = 1,
    Hedge = 2,
    Protect = 3,
}

/// 按优先级取最低有效位为主因。位号一旦发布不得换义。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum Reason {
    RiskStop = 0,
    FeedGap = 1,
    PriceUnavailable = 2,
    SelfCross = 3,
    ExposureCovered = 4,
    PartialFill = 5,
    OtherFilledOffTouch = 6,
    FairReversed = 7,
    LocalEdge = 8,
    HedgeEdge = 9,
    TouchChanged = 10,
    EntryEdge = 11,
    PassiveHedge = 12,
    ProtectiveIoc = 13,
    PeerCancel = 14,
    MakerValue = 15,
    TakerFirst = 16,
    EarlyMaker = 17,
    ParentChanged = 18,
    JointFill = 19,
    PriceThrough = 20,
}
impl Role {
    /// 这些位参与价格判定。其余诊断值不得解释为实际撤单原因。
    pub const fn price_checks(self) -> u32 {
        match self {
            Role::Entry => {
                Reason::FairReversed.bit() | Reason::LocalEdge.bit() | Reason::HedgeEdge.bit()
            }
            Role::Hedge => Reason::LocalEdge.bit(),
            Role::Protect => 0,
        }
    }
}
pub const REASONS: [Reason; 21] = [
    Reason::RiskStop,
    Reason::FeedGap,
    Reason::PriceUnavailable,
    Reason::SelfCross,
    Reason::ExposureCovered,
    Reason::PartialFill,
    Reason::OtherFilledOffTouch,
    Reason::FairReversed,
    Reason::LocalEdge,
    Reason::HedgeEdge,
    Reason::TouchChanged,
    Reason::EntryEdge,
    Reason::PassiveHedge,
    Reason::ProtectiveIoc,
    Reason::PeerCancel,
    Reason::MakerValue,
    Reason::TakerFirst,
    Reason::EarlyMaker,
    Reason::ParentChanged,
    Reason::JointFill,
    Reason::PriceThrough,
];
impl Reason {
    pub const fn bit(self) -> u32 {
        1u32 << (self as u8)
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Test {
    pub fair: f64,
    pub touch: f64,
    pub opposite: f64,
    pub hedge_touch: f64,
    /// 多方要求 fair 严格高于卖一，空方相反。
    pub fair_clear_bp: f64,
    pub local_bp: f64,
    pub hedge_bp: f64,
    pub min_clear_bp: f64,
    pub buffer_bp: f64,
    pub maker_bp: f64,
    pub hedge_maker_bp: f64,
    pub failed: u32,
}
impl Test {
    #[inline]
    pub fn evaluate(side: i8, fair: f64, touch: f64, opposite: f64, hedge_touch: f64) -> Self {
        Self::with_fees(
            side,
            fair,
            touch,
            opposite,
            hedge_touch,
            [MAKER_BP; 2],
            BUFFER_BP,
        )
    }
    /// 交易方向决定价差符号。两腿手续费分别按各自成交名义计算。
    #[inline]
    pub fn with_fees(
        side: i8,
        fair: f64,
        touch: f64,
        opposite: f64,
        hedge_touch: f64,
        [maker_bp, hedge_maker_bp]: [f64; 2],
        buffer_bp: f64,
    ) -> Self {
        let s = side as f64;
        let clear = s * (fair - opposite);
        let local = s * 1e4 * (fair - touch) / fair - maker_bp;
        let hedge = s * 1e4 * (hedge_touch - touch) / touch
            - (maker_bp + hedge_maker_bp * (hedge_touch / touch));
        let mut failed = 0;
        if clear <= fair * 8. * f64::EPSILON {
            failed |= Reason::FairReversed.bit()
        }
        if local <= buffer_bp {
            failed |= Reason::LocalEdge.bit()
        }
        if hedge <= buffer_bp {
            failed |= Reason::HedgeEdge.bit()
        }
        if !matches!(side, 1 | -1)
            || ![fair, touch, opposite, hedge_touch]
                .iter()
                .all(|x| x.is_finite() && *x > 0.)
            || !buffer_bp.is_finite()
            || buffer_bp < 0.
            || ![local, hedge, 1e4 * (clear / fair)]
                .iter()
                .all(|x| x.is_finite())
        {
            failed |= Reason::PriceUnavailable.bit()
        }
        Self {
            fair,
            touch,
            opposite,
            hedge_touch,
            fair_clear_bp: 1e4 * (clear / fair),
            local_bp: local,
            hedge_bp: hedge,
            min_clear_bp: 8e4 * f64::EPSILON,
            buffer_bp,
            maker_bp,
            hedge_maker_bp,
            failed,
        }
    }
    /// 同一个决策时点，仅改变参与价。盘口、FairPrice 和对冲一档保持不变。
    pub fn at_price(self, side: i8, price: f64) -> Self {
        Self::with_fees(
            side,
            self.fair,
            price,
            self.opposite,
            self.hedge_touch,
            [self.maker_bp, self.hedge_maker_bp],
            self.buffer_bp,
        )
    }
    pub fn allowed(self) -> bool {
        self.failed == 0
    }
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct Key {
    pub action: Action,
    pub venue: u8,
    pub side: i8,
    pub role: Role,
    pub run: u64,
    pub decision: u64,
    pub order: u64,
    /// 首次报单 decision。后续改撤永远指向原始报单。
    pub opened_by: u64,
    pub time_us: i64,
    pub version: u32,
    pub asset: u16,
    pub primary: Reason,
    /// 1 为行情探针，2 为离线订单演练，3 为限时实单。严禁与实单共用 run。
    pub source: u8,
    pub reasons: u32,
    pub revision: u32,
}
pub const KEY_LEN: usize = 64;
impl Key {
    /// 明确的小端线格式，不写 Rust 内存布局或指针。
    #[inline]
    pub fn encode(self) -> [u8; KEY_LEN] {
        let mut b = [0; KEY_LEN];
        b[..4].copy_from_slice(b"FCK\0");
        b[4..8].copy_from_slice(&[
            self.action as u8,
            self.venue,
            self.side as u8,
            self.role as u8,
        ]);
        b[8..16].copy_from_slice(&self.run.to_le_bytes());
        b[16..24].copy_from_slice(&self.decision.to_le_bytes());
        b[24..32].copy_from_slice(&self.order.to_le_bytes());
        b[32..40].copy_from_slice(&self.opened_by.to_le_bytes());
        b[40..48].copy_from_slice(&self.time_us.to_le_bytes());
        b[48..52].copy_from_slice(&self.version.to_le_bytes());
        b[52..54].copy_from_slice(&self.asset.to_le_bytes());
        b[54] = self.primary as u8;
        b[55] = self.source;
        b[56..60].copy_from_slice(&self.reasons.to_le_bytes());
        b[60..64].copy_from_slice(&self.revision.to_le_bytes());
        b
    }
    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() != KEY_LEN || &b[..4] != b"FCK\0" {
            return None;
        }
        let k = Self {
            action: match b[4] {
                1 => Action::Place,
                2 => Action::Amend,
                3 => Action::Cancel,
                4 => Action::Invalidate,
                5 => Action::Retain,
                _ => return None,
            },
            venue: b[5],
            side: b[6] as i8,
            role: match b[7] {
                1 => Role::Entry,
                2 => Role::Hedge,
                3 => Role::Protect,
                _ => return None,
            },
            run: u64::from_le_bytes(b[8..16].try_into().ok()?),
            decision: u64::from_le_bytes(b[16..24].try_into().ok()?),
            order: u64::from_le_bytes(b[24..32].try_into().ok()?),
            opened_by: u64::from_le_bytes(b[32..40].try_into().ok()?),
            time_us: i64::from_le_bytes(b[40..48].try_into().ok()?),
            version: u32::from_le_bytes(b[48..52].try_into().ok()?),
            asset: u16::from_le_bytes(b[52..54].try_into().ok()?),
            primary: *REASONS.get(b[54] as usize)?,
            source: b[55],
            reasons: u32::from_le_bytes(b[56..60].try_into().ok()?),
            revision: u32::from_le_bytes(b[60..64].try_into().ok()?),
        };
        k.valid().then_some(k)
    }
    #[inline]
    pub(crate) fn valid(self) -> bool {
        let k = self;
        k.venue <= 2
            && matches!(k.side, 1 | -1)
            && matches!(k.source, 1..=3)
            && k.run != 0
            && k.decision >= k.opened_by
            && k.opened_by > 0
            && k.order != 0
            && k.version > 0
            && k.time_us >= 0
            && k.revision != 0
            && k.reasons >> REASONS.len() == 0
            && k.reasons.trailing_zeros() == k.primary as u32
            && (k.action != Action::Retain
                || (k.role == Role::Entry && k.reasons == Reason::HedgeEdge.bit()))
            && (k.action == Action::Place) == (k.opened_by == k.decision)
    }
}

/// 由订单槽独占。只有改价确认才切换当前版本。
#[derive(Clone, Copy, Debug)]
pub struct Version {
    pub order: u64,
    pub opened_by: u64,
    pub since: u64,
    pub number: u32,
}
impl Version {
    pub fn first(order: u64, decision: u64) -> Self {
        Self {
            order,
            opened_by: decision,
            since: decision,
            number: 1,
        }
    }
    pub fn amended(self, decision: u64) -> Option<Self> {
        if decision <= self.since {
            return None;
        }
        Some(Self {
            since: decision,
            number: self.number.checked_add(1)?,
            ..self
        })
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Evidence {
    pub key: Key,
    pub version_by: u64,
    pub quote_seq: u64,
    pub old_price: Option<f64>,
    pub proposed_price: Option<f64>,
    pub test: Option<Test>,
    pub queue_before: Option<QueueL1>,
    pub previous_pass: Option<Test>,
    pub previous_pass_seq: Option<u64>,
}
/// 复核一张已生效的订单。外部必须传入所有状态原因，任何状态限制优先于留单。
#[derive(Clone, Copy, Default, Debug)]
pub struct Policy {
    pub retain_original: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct LiveReview {
    pub side: i8,
    pub role: Role,
    pub price: f64,
    pub candidate: Test,
    pub constraints: u32,
    pub may_amend: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum Outcome {
    Keep,
    Retain(Test),
    Amend,
    Cancel(u32),
}
impl Policy {
    #[inline]
    pub fn review(self, r: LiveReview) -> Outcome {
        let candidate = r.candidate;
        let mut failed = r.constraints
            | (candidate.failed & (r.role.price_checks() | Reason::PriceUnavailable.bit()));
        if !matches!(r.side, -1 | 1) || !r.price.is_finite() || r.price <= 0. {
            failed |= Reason::PriceUnavailable.bit();
        }
        if failed == 0 {
            return if r.may_amend && candidate.touch != r.price {
                Outcome::Amend
            } else {
                Outcome::Keep
            };
        }
        if self.retain_original
            && r.role == Role::Entry
            && r.constraints == 0
            && failed == Reason::HedgeEdge.bit()
            && (candidate.touch - r.price) * f64::from(r.side) > 0.
        {
            let old = candidate.at_price(r.side, r.price);
            if old.allowed() {
                return Outcome::Retain(old);
            }
        }
        Outcome::Cancel(failed)
    }
}

/// 单所单侧的只读价格探针，入选和撤回均为意图，未模拟排位成交或交易回报。
#[derive(Default)]
pub struct Probe {
    live: Option<(Version, Test)>,
    queue: Option<QueueL1>,
    broken: bool,
    retaining: bool,
    pass_seq: Option<u64>,
}
impl Probe {
    #[inline]
    pub fn level(&mut self, px: f64, size: f64, source_us: i64) {
        self.queue = self.queue.and_then(|q| q.update(px, size, source_us));
    }
    pub fn invalidate(&mut self) {
        self.queue = None;
        self.broken = self.live.is_some();
    }
    pub fn observe(&mut self, input: Review, seq: &mut u64) -> Option<Evidence> {
        self.review(input, seq, Policy::default())
    }
    pub fn active(&self) -> bool {
        self.live.is_some()
    }
    pub fn review(&mut self, input: Review, seq: &mut u64, policy: Policy) -> Option<Evidence> {
        let Review {
            run,
            revision,
            asset,
            venue,
            side,
            now,
            quote_seq,
            test,
            level,
        } = input;
        let old = self.live;
        let mut fail = if self.broken {
            Reason::FeedGap.bit()
        } else {
            test.map_or(Reason::PriceUnavailable.bit(), |t| t.failed)
        };
        if fail >> REASONS.len() != 0 {
            fail = Reason::PriceUnavailable.bit();
        }
        let mut retained = None;
        let (action, reasons) = match old {
            None if fail == 0 => (Action::Place, Reason::EntryEdge.bit()),
            None => return None,
            Some(_) if fail & (Reason::FeedGap.bit() | Reason::PriceUnavailable.bit()) != 0 => {
                (Action::Invalidate, fail)
            }
            Some((v, last)) => {
                let candidate = test?;
                match policy.review(LiveReview {
                    side,
                    role: Role::Entry,
                    price: last.touch,
                    candidate,
                    constraints: 0,
                    may_amend: true,
                }) {
                    Outcome::Cancel(bits) => (Action::Cancel, bits),
                    Outcome::Amend => (Action::Amend, Reason::TouchChanged.bit()),
                    Outcome::Retain(at_rest) if !self.retaining => {
                        retained = Some(at_rest);
                        (Action::Retain, Reason::HedgeEdge.bit())
                    }
                    outcome => {
                        self.retaining = matches!(outcome, Outcome::Retain(_));
                        self.live = Some((
                            v,
                            if let Outcome::Retain(t) = outcome {
                                t
                            } else {
                                candidate
                            },
                        ));
                        self.pass_seq = Some(quote_seq);
                        return None;
                    }
                }
            }
        };
        self.broken = false;
        *seq += 1;
        let v = old.map_or_else(|| Version::first(*seq, *seq), |o| o.0);
        let k = Key {
            action,
            venue,
            side,
            role: Role::Entry,
            run,
            decision: *seq,
            order: v.order,
            opened_by: v.opened_by,
            time_us: now,
            version: v.number,
            asset,
            primary: REASONS[reasons.trailing_zeros() as usize],
            source: 1,
            reasons,
            revision,
        };
        let proposed_price = test
            .filter(|_| matches!(action, Action::Place | Action::Amend))
            .map(|t| t.touch);
        let event = Evidence {
            key: k,
            version_by: v.since,
            quote_seq,
            old_price: old.map(|o| o.1.touch),
            proposed_price,
            test,
            queue_before: self.queue,
            previous_pass: old.map(|o| o.1),
            previous_pass_seq: self.pass_seq,
        };
        // 影子报价没有交易所回报。明确假定改价即生效，禁止将它当实单版本。
        self.retaining = retained.is_some();
        self.live = match action {
            Action::Retain => retained.map(|t| (v, t)),
            Action::Place => test.map(|t| (v, t)),
            Action::Amend => v.amended(*seq).zip(test),
            _ => None,
        };
        self.pass_seq = self.live.map(|_| quote_seq);
        self.queue = proposed_price.and_then(|px| QueueL1::join(px, level.0, level.1));
        Some(event)
    }
}
#[derive(Clone, Copy)]
pub struct Review {
    pub run: u64,
    pub revision: u32,
    pub asset: u16,
    pub venue: u8,
    pub side: i8,
    pub now: i64,
    pub quote_seq: u64,
    pub test: Option<Test>,
    pub level: (f64, i64),
}
