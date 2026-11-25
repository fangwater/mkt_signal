//! Clock-driven control state shared by independently logged-on trade subscriptions.

use crate::{
    proto::{
        api_limit_2::ApiLimitRequest,
        trade_routing_2::{
            trade_subscription::{PublicationType, SubscriptionScope},
            trade_subscription_status::StatusCode,
            AccountSummaryParameters, TradeSubscription,
        },
        trading_account_2::{account, Account, AccountsRequest},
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
pub const SUBSCRIPTION_ID: u32 = 3;
pub const ORDERS: u32 = SubscriptionScope::Orders as u32;
pub const POSITIONS: u32 = SubscriptionScope::Positions as u32;
pub const ACCOUNT_SUMMARY: u32 = SubscriptionScope::AccountSummary as u32;

/// AccountSummaryStatus field numbers in WebAPI 2.303.
pub mod summary_field {
    pub const CURRENCY: u32 = 4;
    pub const TOTAL_MARGIN: u32 = 6;
    pub const POSITION_MARGIN: u32 = 7;
    pub const PURCHASING_POWER: u32 = 8;
    pub const OTE: u32 = 9;
    pub const CURRENT_BALANCE: u32 = 15;
    pub const CASH_RESERVE: u32 = 40;

    pub const REQUESTED: [u32; 7] = [
        CURRENCY,
        TOTAL_MARGIN,
        POSITION_MARGIN,
        PURCHASING_POWER,
        OTE,
        CURRENT_BALANCE,
        CASH_RESERVE,
    ];
}

#[derive(Clone, Copy)]
pub enum Subscription {
    Orders { read_only: bool },
    AccountMonitor,
}

impl Subscription {
    fn scopes(self) -> &'static [u32] {
        match self {
            Self::Orders { .. } => &[ORDERS],
            Self::AccountMonitor => &[POSITIONS, ACCOUNT_SUMMARY],
        }
    }

    fn request(self, account_id: i32) -> Result<ClientMsg> {
        let mut request = TradeSubscription {
            id: SUBSCRIPTION_ID,
            subscribe: true,
            account_ids: vec![u32::try_from(account_id)?],
            publication_type: Some(PublicationType::Accounts as u32),
            subscription_scopes: self.scopes().to_vec(),
            ..Default::default()
        };
        match self {
            Self::Orders { .. } => request.include_cross_orders = Some(true),
            Self::AccountMonitor => {
                request.confirmed_positions_only = Some(false);
                request.account_summary_parameters = Some(AccountSummaryParameters {
                    requested_fields: summary_field::REQUESTED.to_vec(),
                    ..Default::default()
                });
            }
        }
        Ok(ClientMsg {
            trade_subscriptions: vec![request],
            ..Default::default()
        })
    }
}

pub struct TradeSession {
    pub login: LogonSession,
    account_id: i32,
    subscription: Subscription,
    bound_account: Option<Account>,
    subscription_written: bool,
    subscribed: bool,
    completed_scopes: Vec<u32>,
    deadline: Option<Instant>,
    next_ping: Instant,
    ping_interval: Duration,
    ping: Option<(String, i64, Instant)>,
}

impl TradeSession {
    pub fn from_logon(
        frame: &ServerMsg,
        account_id: i32,
        subscription: Subscription,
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
            subscription,
            bound_account: None,
            subscription_written: false,
            subscribed: false,
            completed_scopes: Vec::new(),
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
        self.subscribed && self.completed_scopes.len() == self.subscription.scopes().len()
    }

    pub fn scope_complete(&self, scope: u32) -> bool {
        self.completed_scopes.contains(&scope)
    }

    pub fn scope_ready(&self, scope: u32) -> bool {
        self.subscribed && self.scope_complete(scope)
    }

    pub fn account(&self) -> Option<&Account> {
        self.bound_account.as_ref()
    }

    pub fn accepts_updates(&self) -> bool {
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
                ensure!(self.bound_account.is_none(), "ambiguous CQG account");
                ensure!(!account.is_unauthorized(), "CQG account is unauthorized");
                ensure!(
                    !matches!(self.subscription, Subscription::Orders { read_only: false })
                        || !account.is_view_only(),
                    "CQG account is view-only"
                );
                ensure!(
                    !matches!(self.subscription, Subscription::Orders { read_only: false })
                        || !account.pre_trade_mid_market_mark_required(),
                    "CQG account requires a pre-trade mid-market mark"
                );
                ensure!(
                    account.account_connection_status.is_none_or(
                        |status| status == account::AccountConnectionStatus::Connected as u32
                    ),
                    "CQG account requires a separate authorization"
                );
                self.bound_account = Some(account.clone());
            }
            if report.is_report_complete() {
                ensure!(
                    self.bound_account.is_some(),
                    "configured CQG account is absent"
                );
                self.deadline = Some(now + CONTROL_TIMEOUT);
                out.push(self.subscription.request(self.account_id)?);
            }
        }
        for status in frame
            .trade_subscription_statuses
            .iter()
            .filter(|s| s.id == SUBSCRIPTION_ID)
        {
            if !self.subscription_written {
                continue;
            }
            match StatusCode::try_from(status.status_code as i32) {
                Ok(StatusCode::Success) => self.subscribed = self.bound_account.is_some(),
                Ok(StatusCode::Disconnected) => {
                    self.subscribed = false;
                    self.deadline.get_or_insert(now + CONTROL_TIMEOUT);
                }
                _ => anyhow::bail!("CQG trade subscription failed ({})", status.status_code),
            }
        }
        Ok(out)
    }

    /// Apply completion after ingesting every status in this frame.
    pub fn finish_frame(&mut self, frame: &ServerMsg) {
        if self.subscription_written {
            for scope in frame
                .trade_snapshot_completions
                .iter()
                .filter(|completion| completion.subscription_id == SUBSCRIPTION_ID)
                .flat_map(|completion| &completion.subscription_scopes)
            {
                if self.subscription.scopes().contains(scope)
                    && !self.completed_scopes.contains(scope)
                {
                    self.completed_scopes.push(*scope);
                }
            }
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
                "account binding or trade subscription control timed out",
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
        let mut session =
            TradeSession::from_logon(&logon, 1, Subscription::Orders { read_only: false }, start)
                .unwrap();
        session.bound_account = Some(Account::default());
        session.subscription_written();
        let status = |status_code| ServerMsg {
            trade_subscription_statuses: vec![TradeSubscriptionStatus {
                id: SUBSCRIPTION_ID,
                status_code,
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut initial = status(0);
        initial.trade_snapshot_completions = vec![TradeSnapshotCompletion {
            subscription_id: SUBSCRIPTION_ID,
            subscription_scopes: vec![ORDERS],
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
        let mut session =
            TradeSession::from_logon(&logon, 1, Subscription::Orders { read_only: false }, start)
                .unwrap();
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
