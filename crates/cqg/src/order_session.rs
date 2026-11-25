//! Clock-driven control state for one independently logged-on ORDERS connection.

use crate::{
    proto::{
        api_limit_2::ApiLimitRequest,
        trade_routing_2::{trade_subscription, TradeSubscription},
        trading_account_2::{account, AccountsRequest},
        user_session_2::Ping,
        web_api_2::{ClientMsg, InformationRequest, ServerMsg},
    },
    session::{self, LogonSession},
    transport::{RestartRequired, CONTROL_TIMEOUT},
};
use anyhow::{ensure, Context, Result};
use std::time::{Duration, Instant};

pub const ACCOUNTS_ID: u32 = 1;
pub const LIMITS_ID: u32 = 2;
pub const ORDERS_ID: u32 = 3;
const SCOPE: u32 = trade_subscription::SubscriptionScope::Orders as u32;

pub struct OrderSession {
    pub login: LogonSession,
    account_id: i32,
    read_only: bool,
    accounts_seen: bool,
    subscription_written: bool,
    subscribed: bool,
    complete: bool,
    deadline: Option<Instant>,
    next_ping: Instant,
    ping_interval: Duration,
    ping: Option<(String, i64, Instant)>,
}

impl OrderSession {
    pub fn from_logon(
        frame: &ServerMsg,
        account_id: i32,
        read_only: bool,
        now: Instant,
    ) -> Result<Self> {
        let result = frame
            .logon_result
            .as_ref()
            .context("CQG expected LogonResult")?;
        let login = session::parse_logon_result(result)?;
        let ping_interval = Duration::from_secs(
            login
                .inactivity_timeout_minutes
                .filter(|&minutes| minutes > 0)
                .map_or(20, |minutes| (u64::from(minutes) * 60 / 3).min(20)),
        );
        Ok(Self {
            login,
            account_id,
            read_only,
            accounts_seen: false,
            subscription_written: false,
            subscribed: false,
            complete: false,
            deadline: Some(now + CONTROL_TIMEOUT),
            next_ping: now + ping_interval,
            ping_interval,
            ping: None,
        })
    }

    pub fn startup_requests() -> [InformationRequest; 2] {
        [
            InformationRequest {
                id: ACCOUNTS_ID,
                accounts_request: Some(AccountsRequest::default()),
                ..Default::default()
            },
            InformationRequest {
                id: LIMITS_ID,
                subscribe: Some(true),
                api_limit_request: Some(ApiLimitRequest::default()),
                ..Default::default()
            },
        ]
    }

    pub fn ready(&self) -> bool {
        self.subscribed && self.complete
    }

    pub fn accepts_orders(&self) -> bool {
        self.subscription_written
    }

    pub fn subscription_written(&mut self) {
        self.subscription_written = true;
    }

    pub fn control(
        &mut self,
        frame: &ServerMsg,
        now: Instant,
        now_us: i64,
    ) -> Result<Vec<ClientMsg>> {
        let mut out = Vec::new();
        if frame.logged_off.is_some() {
            return Err(RestartRequired("logged off by server").into());
        }
        if let Some(ping) = &frame.ping {
            out.push(session::pong(ping, self.login.base_time, now_us));
        }
        if let Some(pong) = &frame.pong {
            if self.ping.as_ref().is_some_and(|(token, sent, _)| {
                pong.token.as_ref() == Some(token) && pong.ping_utc_time == *sent
            }) {
                self.ping = None;
            }
        }
        for report in frame
            .information_reports
            .iter()
            .filter(|report| report.id == ACCOUNTS_ID)
        {
            ensure!(
                report.status_code == 0,
                "CQG accounts request failed ({})",
                report.status_code
            );
            let accounts = report
                .accounts_report
                .as_ref()
                .context("missing CQG AccountsReport")?;
            for account in accounts
                .brokerages
                .iter()
                .flat_map(|b| &b.sales_series)
                .flat_map(|s| &s.accounts)
                .filter(|account| account.account_id == self.account_id)
            {
                ensure!(!self.accounts_seen, "ambiguous CQG account");
                ensure!(!account.is_unauthorized(), "CQG account is unauthorized");
                ensure!(
                    self.read_only || !account.is_view_only(),
                    "CQG account is view-only"
                );
                ensure!(
                    self.read_only || !account.pre_trade_mid_market_mark_required(),
                    "CQG account requires a pre-trade mid-market mark"
                );
                ensure!(
                    account.account_connection_status.is_none_or(
                        |status| status == account::AccountConnectionStatus::Connected as u32
                    ),
                    "CQG account requires a separate authorization"
                );
                self.accounts_seen = true;
            }
            if report.is_report_complete() {
                ensure!(self.accounts_seen, "configured CQG account is absent");
                self.deadline = Some(now + CONTROL_TIMEOUT);
                out.push(ClientMsg {
                    trade_subscriptions: vec![TradeSubscription {
                        id: ORDERS_ID,
                        subscription_scopes: vec![SCOPE],
                        publication_type: Some(
                            trade_subscription::PublicationType::Accounts as u32,
                        ),
                        account_ids: vec![u32::try_from(self.account_id)?],
                        subscribe: true,
                        include_cross_orders: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                });
            }
        }
        for status in frame
            .trade_subscription_statuses
            .iter()
            .filter(|s| s.id == ORDERS_ID)
        {
            if !self.subscription_written {
                continue;
            }
            match status.status_code {
                0 => self.subscribed = self.accounts_seen,
                1 => {
                    self.subscribed = false;
                    self.deadline.get_or_insert(now + CONTROL_TIMEOUT);
                }
                _ => anyhow::bail!("CQG ORDERS subscription failed ({})", status.status_code),
            }
        }
        Ok(out)
    }

    /// Call after ingesting every order in the frame, including metadata-dependent orders.
    pub fn finish_frame(&mut self, frame: &ServerMsg) {
        if self.subscription_written
            && frame.trade_snapshot_completions.iter().any(|completion| {
                completion.subscription_id == ORDERS_ID
                    && completion.subscription_scopes.contains(&SCOPE)
            })
        {
            self.complete = true;
        }
        if self.ready() {
            self.deadline = None;
        }
    }

    pub fn tick(
        &mut self,
        now: Instant,
        now_us: i64,
    ) -> Result<Option<ClientMsg>, RestartRequired> {
        if self.deadline.is_some_and(|deadline| now >= deadline) {
            return Err(RestartRequired(
                "account binding or ORDERS control timed out",
            ));
        }
        if let Some((_, _, deadline)) = &self.ping {
            if now >= *deadline {
                return Err(RestartRequired("application Pong timed out"));
            }
            return Ok(None);
        }
        if now < self.next_ping {
            return Ok(None);
        }
        self.next_ping = now + self.ping_interval;
        let token = now_us.to_string();
        let sent = self.login.base_time.offset_ms(now_us);
        self.ping = Some((token.clone(), sent, now + CONTROL_TIMEOUT));
        Ok(Some(ClientMsg {
            ping: Some(Ping {
                token: Some(token),
                ping_utc_time: sent,
            }),
            ..Default::default()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::{
        trade_routing_2::{TradeSnapshotCompletion, TradeSubscriptionStatus},
        user_session_2::{LogonResult, Pong},
    };

    #[test]
    fn subscription_resumes_without_a_second_completion_and_duplicate_disconnect_cannot_extend_timeout(
    ) {
        let start = Instant::now();
        let logon = ServerMsg {
            logon_result: Some(LogonResult {
                protocol_version_major: 2,
                protocol_version_minor: 303,
                base_time: "2026-01-01T00:00:00Z".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut session = OrderSession::from_logon(&logon, 1, false, start).unwrap();
        session.accounts_seen = true;
        session.subscription_written();
        let status = |status_code| ServerMsg {
            trade_subscription_statuses: vec![TradeSubscriptionStatus {
                id: ORDERS_ID,
                status_code,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut initial = status(0);
        initial.trade_snapshot_completions = vec![TradeSnapshotCompletion {
            subscription_id: ORDERS_ID,
            subscription_scopes: vec![SCOPE],
        }];
        session.control(&initial, start, 0).unwrap();
        session.finish_frame(&initial);
        assert!(session.ready());
        session.control(&status(1), start, 0).unwrap();
        session.finish_frame(&status(1));
        assert!(!session.ready());
        session
            .control(&status(0), start + Duration::from_secs(1), 0)
            .unwrap();
        session.finish_frame(&status(0));
        assert!(session.ready());
        session
            .control(&status(1), start + Duration::from_secs(2), 0)
            .unwrap();
        session
            .control(&status(1), start + Duration::from_secs(3), 0)
            .unwrap();
        assert!(session
            .tick(start + Duration::from_secs(2) + CONTROL_TIMEOUT, 0)
            .is_err());
    }

    #[test]
    fn control_deadline_without_network_and_active_ping_correlation() {
        let start = Instant::now();
        let logon = ServerMsg {
            logon_result: Some(LogonResult {
                protocol_version_major: 2,
                protocol_version_minor: 303,
                base_time: "2026-01-01T00:00:00Z".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut session = OrderSession::from_logon(&logon, 1, false, start).unwrap();
        assert!(session.tick(start + CONTROL_TIMEOUT, 0).is_err());

        session.deadline = None;
        let send = start + Duration::from_secs(20);
        let ping = session.tick(send, 1_000).unwrap().unwrap().ping.unwrap();
        let mut response = ServerMsg {
            pong: Some(Pong {
                token: Some("wrong".into()),
                ping_utc_time: ping.ping_utc_time,
                pong_utc_time: ping.ping_utc_time,
            }),
            ..Default::default()
        };
        session.control(&response, send, 1_000).unwrap();
        assert!(session.tick(send + CONTROL_TIMEOUT, 1_000).is_err());
        response.pong.as_mut().unwrap().token = ping.token;
        session.control(&response, send, 1_000).unwrap();
        assert!(session
            .tick(send + CONTROL_TIMEOUT, 1_000)
            .unwrap()
            .is_none());
    }
}
