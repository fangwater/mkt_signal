//! 每个组合按交易通道独立计数，所有标的共用。仅在生成可提交意图时消费额度。
use super::*;
use crate::pre_trade::open_order_rate_limiter::{RequestWindow, WindowHit};

type Caps = [usize; 3];

/// 各数组依次为过去 1、10、60 秒的请求上限或预留。
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenueLimits {
    pub place: Caps,
    pub amend: Caps,
    pub cancel: Caps,
    pub place_and_amend: Caps,
    pub hedge_reserve: Caps,
    pub ioc_reserve: Caps,
    pub risk_cancel_reserve: Caps,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateLimits {
    pub bitget: VenueLimits,
    pub gate: VenueLimits,
    pub binance_rx: VenueLimits,
}

impl RateLimits {
    pub fn reference() -> Result<Self> {
        Ok(serde_json::from_str(include_str!(
            "../../../scripts/fair_cross/rate_limits.json"
        ))?)
    }
    pub(super) fn build(self) -> Result<[Rates; 3]> {
        let ordered = [self.bitget, self.gate, self.binance_rx];
        for (v, c) in ordered.iter().enumerate() {
            for cap in [c.place, c.amend, c.cancel, c.place_and_amend] {
                ensure!(
                    cap[0] > 0 && cap[0] <= cap[1] && cap[1] <= cap[2] && cap[2] <= 1_000_000,
                    "invalid 1s/10s/60s order caps on venue {v}"
                );
            }
            for i in 0..3 {
                let min = c.place[i].min(c.place_and_amend[i]);
                ensure!(
                    c.ioc_reserve[i] < min
                        && c.hedge_reserve[i] < min - c.ioc_reserve[i]
                        && c.risk_cancel_reserve[i] < c.cancel[i],
                    "invalid rate reserve on venue {v}"
                );
            }
        }
        let rx = self.binance_rx;
        ensure!(
            rx.place[1] <= 300 && rx.place[2] <= 1200 && rx.amend[2] <= 300 && rx.cancel[2] <= 1200,
            "Binance RX request limits exceed documented WS quotas"
        );
        Ok(ordered.map(Rates::new))
    }
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Bucket {
    Place,
    Amend,
    Cancel,
    PlaceAndAmend,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Throttle {
    pub at_us: i64,
    pub asset: usize,
    pub venue: usize,
    pub action: Action,
    pub role: Role,
    pub order: Option<i64>,
    pub reasons: u32,
    pub bucket: Bucket,
    pub hit: WindowHit,
}

pub(super) struct Rates {
    caps: VenueLimits,
    place: RequestWindow,
    amend: RequestWindow,
    cancel: RequestWindow,
    combined: RequestWindow,
}

impl Rates {
    fn new(caps: VenueLimits) -> Self {
        Self {
            place: RequestWindow::new(caps.place),
            amend: RequestWindow::new(caps.amend),
            cancel: RequestWindow::new(caps.cancel),
            combined: RequestWindow::new(caps.place_and_amend),
            caps,
        }
    }

    /// 只预检。返回最晚恢复的限制。普通订单不能消耗对冲和紧急减险预留。
    pub(super) fn blocked(
        &mut self,
        now: i64,
        action: Action,
        role: Role,
        urgent: bool,
    ) -> Option<(Bucket, WindowHit)> {
        let c = self.caps;
        let cut = |cap: Caps, reserve: Caps| std::array::from_fn(|i| cap[i] - reserve[i]);
        let tier = |cap: Caps| match role {
            Role::Protect => cap,
            Role::Hedge => cut(cap, c.ioc_reserve),
            Role::Entry => cut(cut(cap, c.hedge_reserve), c.ioc_reserve),
        };
        let mut blocked: Option<(Bucket, WindowHit)> = None;
        let mut check = |w: &mut RequestWindow, bucket, caps| {
            if let Some(hit) = w.blocked(now, caps) {
                if blocked.is_none_or(|(_, h)| hit.retry_us > h.retry_us) {
                    blocked = Some((bucket, hit));
                }
            }
        };
        match action {
            Action::Cancel => check(
                &mut self.cancel,
                Bucket::Cancel,
                if urgent {
                    c.cancel
                } else {
                    cut(c.cancel, c.risk_cancel_reserve)
                },
            ),
            Action::Place | Action::Amend => {
                if action == Action::Place {
                    check(&mut self.place, Bucket::Place, tier(c.place));
                } else {
                    check(&mut self.amend, Bucket::Amend, c.amend);
                }
                check(
                    &mut self.combined,
                    Bucket::PlaceAndAmend,
                    tier(c.place_and_amend),
                );
                // 常规报改不能在撤单额度耗尽时继续铺单。保护 IOC 没有排队余量。
                if role != Role::Protect {
                    let cap = if role == Role::Entry {
                        cut(c.cancel, c.risk_cancel_reserve)
                    } else {
                        c.cancel
                    };
                    check(&mut self.cancel, Bucket::Cancel, cap);
                }
            }
            _ => unreachable!("only wire commands consume quota"),
        }
        blocked
    }

    pub(super) fn record(&mut self, now: i64, action: Action) {
        match action {
            Action::Cancel => self.cancel.record(now),
            Action::Place => {
                self.combined.record(now);
                self.place.record(now);
            }
            Action::Amend => {
                self.combined.record(now);
                self.amend.record(now);
            }
            _ => unreachable!("only wire commands consume quota"),
        }
    }
}

impl Shared {
    pub(super) fn permitted(
        &mut self,
        asset: usize,
        venue: usize,
        action: Action,
        role: Role,
        order: Option<i64>,
        reasons: u32,
    ) -> bool {
        let urgent = role != Role::Entry
            || reasons
                & (Reason::RiskStop.bit()
                    | Reason::FeedGap.bit()
                    | Reason::PriceUnavailable.bit()
                    | Reason::PartialFill.bit()
                    | Reason::SelfCross.bit())
                != 0;
        let Some((bucket, hit)) = self.rates[venue].blocked(self.now, action, role, urgent) else {
            return true;
        };
        let block = Throttle {
            at_us: self.now,
            asset,
            venue,
            action,
            role,
            order,
            reasons,
            bucket,
            hit,
        };
        self.last_throttle[venue] = Some(block);
        self.blocked_count[venue] = self.blocked_count[venue].saturating_add(1);
        false
    }
    pub(super) fn emit(&mut self, intent: Intent) {
        self.rates[usize::from(intent.key.venue)].record(self.now, intent.key.action);
        self.intents.push_back(intent);
    }
}
