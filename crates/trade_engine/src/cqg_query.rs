use cqg::{
    proto::{
        order_2::{OrderStatus, OrderStatusRequest},
        trade_routing_2::HistoricalOrdersRequest,
        web_api_2::{InformationReport, InformationRequest},
    },
    session::BaseTime,
};
use std::time::{Duration, Instant};

pub(crate) const DAY_US: i64 = 86_400_000_000;
pub(crate) const HISTORY_DAYS_BEFORE_SEND: i64 = 4;

#[derive(Clone)]
pub(crate) struct Pending {
    pub symbol: String,
    pub cl_id: String,
    pub client_id: i64,
    pub sent_us: i64,
    pub origin: Origin,
    pub client_query_id: Option<i64>,
    pub order_id: Option<String>,
    pub chain_id: Option<String>,
    pub cancel: bool,
    pub seen: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum Origin {
    Live {
        sent_at: Instant,
        unknown_reported: bool,
    },
    Recovery,
}

pub(crate) fn status_request(order_id: String, account: i32) -> InformationRequest {
    InformationRequest {
        order_status_request: Some(OrderStatusRequest {
            order_id: Some(order_id),
            account_id: Some(account),
        }),
        ..Default::default()
    }
}

pub(crate) fn history_request(
    base: BaseTime,
    from_us: i64,
    to_us: Option<i64>,
    account: i32,
) -> InformationRequest {
    InformationRequest {
        historical_orders_request: Some(HistoricalOrdersRequest {
            from_date: base.offset_ms(from_us),
            to_date: to_us.map(|value| base.offset_ms(value)),
            account_ids: vec![account],
            include_cross_orders: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[derive(Default)]
pub(crate) struct Evidence {
    pub statuses: Vec<OrderStatus>,
    pub complete: bool,
    pub full: bool,
    seen_payload: bool,
}

impl Evidence {
    pub fn add(&mut self, mut report: InformationReport, account: i32, history: bool) {
        let data = if history {
            report.historical_orders_report.take().map(|r| {
                let full = !r.order_status_limit_reached() && !r.transaction_status_limit_reached();
                (r.order_statuses, full)
            })
        } else {
            report
                .order_status_report
                .take()
                .map(|r| (r.order_status.into_iter().collect(), true))
        };
        if let Some((orders, full)) = data {
            let valid = orders.iter().all(|order| order.account_id == account);
            self.statuses.extend(
                orders
                    .into_iter()
                    .filter(|order| order.account_id == account),
            );
            self.full = (!self.seen_payload || self.full) && full && valid;
            self.seen_payload = true;
        }
        self.complete = report.is_report_complete() || report.status_code != 0;
        if report.status_code != 0 || (self.complete && !self.seen_payload) {
            self.full = false;
        }
    }
}

pub(crate) fn proves_absence(
    pending: &Pending,
    snapshot_started_us: Option<i64>,
    history: &Evidence,
    grace: Option<Duration>,
) -> bool {
    matches!(pending.origin, Origin::Recovery)
        && !pending.cancel
        && !pending.seen
        && pending.order_id.is_none()
        && history.complete
        && history.full
        && grace.is_some_and(|grace| {
            snapshot_started_us.is_some_and(|snapshot| {
                let elapsed = snapshot.saturating_sub(pending.sent_us);
                elapsed >= grace.as_micros() as i64
                    && elapsed < (30 - HISTORY_DAYS_BEFORE_SEND) * DAY_US
            })
        })
}

pub(crate) fn retry_delay(attempt: u32) -> Duration {
    Duration::from_secs((1_u64 << attempt.min(9)).min(300))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqg::proto::trade_routing_2::HistoricalOrdersReport;

    #[test]
    fn cqg_double_empty_requires_propagation_and_no_prior_receipt() {
        let mut pending = Pending {
            symbol: "CME:EPZ26".into(),
            cl_id: "cl".into(),
            client_id: 1,
            sent_us: 10_000_000,
            origin: Origin::Recovery,
            client_query_id: Some(10),
            order_id: None,
            chain_id: None,
            cancel: false,
            seen: false,
        };
        let mut evidence = Evidence::default();
        evidence.add(InformationReport::default(), 9, true);
        let grace = Some(Duration::from_secs(2));
        assert!(!proves_absence(
            &pending,
            Some(13_000_000),
            &evidence,
            grace
        ));
        let mut evidence = Evidence::default();
        evidence.add(
            InformationReport {
                historical_orders_report: Some(HistoricalOrdersReport::default()),
                ..Default::default()
            },
            9,
            true,
        );
        assert!(!proves_absence(
            &pending,
            Some(11_999_999),
            &evidence,
            grace
        ));
        assert!(proves_absence(&pending, Some(12_000_000), &evidence, grace));
        pending.seen = true;
        assert!(!proves_absence(
            &pending,
            Some(12_000_000),
            &evidence,
            grace
        ));
    }
}
