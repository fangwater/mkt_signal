//! Sliding CQG rate windows and information-request processing slots.

use crate::proto::api_limit_2::{
    ApiLimit as Kind, ApiLimitEntryStatusCode as Code, ApiLimitReport,
};
use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Pong,
    Control,
    Account,
    TradeSubscription,
    MarketSubscribe,
    MarketUnsubscribe,
    Information,
    New,
    Cancel,
    Contract,
    Resolve,
    Entitlement,
    Status,
    History,
}

impl Class {
    fn rates(self) -> &'static [Kind] {
        use Kind::*;
        match self {
            Self::Pong | Self::Control | Self::TradeSubscription => &[ClientMessagesRate],
            Self::MarketSubscribe | Self::MarketUnsubscribe => {
                &[ClientMessagesRate, MarketDataSubscriptionRate]
            }
            Self::Account => &[
                ClientMessagesRate,
                InformationRequestsRate,
                AccountsRequestsRate,
            ],
            Self::New | Self::Cancel => &[
                ClientMessagesRate,
                OrderRequestsRate,
                OrderRequestsAccountRate,
            ],
            Self::Information | Self::Contract | Self::Entitlement | Self::History => {
                &[ClientMessagesRate, InformationRequestsRate]
            }
            Self::Resolve => &[
                ClientMessagesRate,
                InformationRequestsRate,
                SymbolResolutionRequestsRate,
            ],
            Self::Status => &[
                ClientMessagesRate,
                InformationRequestsRate,
                OrderStatusRequestsRate,
            ],
        }
    }

    pub fn slot(self) -> Option<Kind> {
        match self {
            Self::MarketSubscribe => Some(Kind::MarketDataSubscriptions),
            Self::History => Some(Kind::HistoricalOrdersRequestsInProcessing),
            Self::Entitlement => Some(Kind::OrderEntitlementRequestsInProcessing),
            _ => None,
        }
    }

    pub fn priority(self) -> u8 {
        match self {
            Self::Pong => 0,
            Self::Control | Self::Account | Self::TradeSubscription | Self::Information => 1,
            Self::Cancel => 2,
            Self::Status | Self::History => 3,
            _ => 4,
        }
    }
}

struct Rate {
    default: (usize, Duration),
    current: Option<(usize, Duration)>,
    sent: VecDeque<Instant>,
}

pub struct Limits {
    rates: HashMap<Kind, Rate>,
    slots: HashMap<Kind, Option<usize>>,
    history_days: Option<u32>,
}

impl Default for Limits {
    fn default() -> Self {
        use Kind::*;
        let rates = [
            (ClientMessagesRate, 1000, 10),
            (MarketDataSubscriptionRate, usize::MAX, 1),
            (InformationRequestsRate, 1000, 100),
            (AccountsRequestsRate, 100, 86400),
            (OrderRequestsRate, 300, 10),
            (OrderRequestsAccountRate, 10, 1),
            (OrderStatusRequestsRate, 5, 5),
            (SymbolResolutionRequestsRate, 10000, 86400),
        ]
        .into_iter()
        .map(|(kind, count, seconds)| {
            let window = (count, Duration::from_secs(seconds));
            (
                kind,
                Rate {
                    default: window,
                    current: Some(window),
                    sent: VecDeque::new(),
                },
            )
        })
        .collect();
        Self {
            rates,
            slots: [
                (HistoricalOrdersRequestsInProcessing, Some(1)),
                (OrderEntitlementRequestsInProcessing, Some(100)),
                (TradeSubscriptions, Some(200)),
                (MarketDataSubscriptions, Some(200)),
                (TradeSubscriptionsAccounts, Some(200)),
            ]
            .into_iter()
            .collect(),
            history_days: Some(30),
        }
    }
}

impl Limits {
    pub fn apply(&mut self, report: &ApiLimitReport) {
        for entry in &report.limit_entries {
            let (Some(kind), Some(code)) = (
                entry.limit.and_then(|v| Kind::try_from(v as i32).ok()),
                entry
                    .status_code
                    .and_then(|v| Code::try_from(v as i32).ok()),
            ) else {
                continue;
            };
            if kind == Kind::HistoricalOrdersDays {
                self.history_days = match code {
                    Code::Success => entry.value.or(Some(30)),
                    Code::Failure => Some(30),
                    Code::NotFound => None,
                    Code::Unspecified => self.history_days,
                };
            }
            if let Some(rate) = self.rates.get_mut(&kind) {
                match code {
                    Code::Success => {
                        rate.current = entry
                            .value
                            .zip(entry.period_sec.filter(|&p| p > 0))
                            .map(|(n, p)| (n as usize, Duration::from_secs(u64::from(p))))
                            .or(Some(rate.default));
                    }
                    Code::Failure => rate.current = Some(rate.default),
                    Code::NotFound => rate.current = None,
                    Code::Unspecified => {}
                }
            }
            if let Some(slots) = self.slots.get_mut(&kind) {
                match code {
                    Code::Success => {
                        *slots = entry
                            .value
                            .map(|v| v as usize)
                            .or(Some(default_slots(kind)))
                    }
                    Code::Failure => *slots = Some(default_slots(kind)),
                    Code::NotFound => *slots = None,
                    Code::Unspecified => {}
                }
            }
        }
    }

    pub fn history_days(&self) -> Option<u32> {
        self.history_days
    }

    pub fn slot_available(&self, class: Class, in_processing: usize) -> bool {
        if class == Class::TradeSubscription {
            return [Kind::TradeSubscriptions, Kind::TradeSubscriptionsAccounts]
                .into_iter()
                .all(|kind| self.slots[&kind].is_none_or(|limit| limit > 0));
        }
        if class == Class::Status {
            return in_processing < 100;
        }
        class
            .slot()
            .and_then(|kind| self.slots[&kind])
            .is_none_or(|limit| in_processing < limit)
    }

    pub fn retry_at(&self, class: Class, now: Instant) -> Option<Instant> {
        class
            .rates()
            .iter()
            .filter_map(|kind| {
                let rate = &self.rates[kind];
                let (limit, period) = rate.current?;
                if limit == 0 {
                    return Some(now + period);
                }
                // Keep one envelope available for Pong and, when possible,
                // another for risk-reducing cancellation and reconciliation.
                let reserve = match kind {
                    Kind::ClientMessagesRate if class != Class::Pong => {
                        (1 + usize::from(class == Class::New)).min(limit - 1)
                    }
                    Kind::InformationRequestsRate
                        if matches!(
                            class,
                            Class::Contract | Class::Resolve | Class::Entitlement
                        ) =>
                    {
                        usize::from(limit > 1)
                    }
                    _ => 0,
                };
                let effective = limit - reserve;
                let oldest_counted = rate.sent.len().checked_sub(effective)?;
                let retry = rate.sent[oldest_counted] + period;
                (retry > now).then_some(retry)
            })
            .max()
    }

    /// Record when handing the message off to the socket, including an ambiguous write.
    pub fn written(&mut self, class: Class, now: Instant) {
        for kind in class.rates() {
            let rate = self.rates.get_mut(kind).expect("configured CQG rate");
            // Retain recent history across changes to the period. CQG's default
            // longest window is one day.
            let retain = rate
                .current
                .map_or(rate.default.1, |(_, p)| p.max(rate.default.1));
            while rate
                .sent
                .front()
                .is_some_and(|&at| now.duration_since(at) >= retain)
            {
                rate.sent.pop_front();
            }
            rate.sent.push_back(now);
        }
    }
}

fn default_slots(kind: Kind) -> usize {
    match kind {
        Kind::HistoricalOrdersRequestsInProcessing => 1,
        Kind::TradeSubscriptions
        | Kind::TradeSubscriptionsAccounts
        | Kind::MarketDataSubscriptions => 200,
        _ => 100,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::api_limit_2::ApiLimitEntry;

    #[test]
    fn report_controls_sliding_windows_and_separate_processing_slots() {
        let mut limits = Limits::default();
        let now = Instant::now();
        let report = |code: Code| ApiLimitReport {
            limit_entries: vec![
                ApiLimitEntry {
                    limit: Some(Kind::OrderRequestsAccountRate as u32),
                    status_code: Some(code as u32),
                    value: Some(1),
                    period_sec: Some(3),
                    ..Default::default()
                },
                ApiLimitEntry {
                    limit: Some(Kind::HistoricalOrdersRequestsInProcessing as u32),
                    status_code: Some(code as u32),
                    value: Some(2),
                    ..Default::default()
                },
            ],
        };
        limits.apply(&report(Code::Success));
        assert_eq!(limits.retry_at(Class::New, now), None);
        assert_eq!(limits.retry_at(Class::New, now), None);
        limits.written(Class::Cancel, now);
        assert_eq!(
            limits.retry_at(Class::New, now),
            Some(now + Duration::from_secs(3))
        );
        assert_eq!(limits.retry_at(Class::Status, now), None);
        assert_eq!(limits.retry_at(Class::Pong, now), None);
        assert!(!limits.slot_available(Class::History, 2));
        assert!(limits.slot_available(Class::History, 1));
        limits.apply(&report(Code::NotFound));
        assert_eq!(limits.retry_at(Class::New, now), None);
        assert!(limits.slot_available(Class::History, 2));
        limits.apply(&report(Code::Failure));
        assert!(limits.slot_available(Class::History, 0));
        assert!(!limits.slot_available(Class::History, 1));
    }
}
