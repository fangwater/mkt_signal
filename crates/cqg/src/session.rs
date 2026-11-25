//! CQG session messages and time conversion, independent of transport and clocks.

use crate::proto::{
    api_limit_2::ApiLimitRequest,
    user_session_2::{self, Logoff, Logon, LogonResult, Ping, Pong},
    web_api_2::{
        ClientMsg, InformationRequest, ProtocolVersionMajor, ProtocolVersionMinor, ServerMsg,
    },
};
use crate::transport::{RestartRequired, CONTROL_TIMEOUT};
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, NaiveDateTime};
use prost_types::Timestamp;
use std::{
    fmt,
    time::{Duration, Instant},
};

pub const PROTOCOL_MAJOR: u32 = ProtocolVersionMajor::ProtocolVersionMajor as u32;
pub const PROTOCOL_MINOR: u32 = ProtocolVersionMinor::ProtocolVersionMinor as u32;

pub enum Credentials<'a> {
    Password {
        username: &'a str,
        password: &'a str,
        one_time_password: Option<&'a str>,
        client_app_id: &'a str,
        private_label: Option<&'a str>,
    },
    AccessToken(&'a str),
}

pub fn logon(credentials: Credentials<'_>, client_version: &str) -> Result<ClientMsg> {
    ensure!(!client_version.is_empty(), "missing CQG client version");
    let mut logon = Logon {
        client_version: client_version.into(),
        protocol_version_major: Some(PROTOCOL_MAJOR),
        protocol_version_minor: Some(PROTOCOL_MINOR),
        drop_concurrent_session: Some(false),
        ..Default::default()
    };
    match credentials {
        Credentials::Password {
            username,
            password,
            one_time_password,
            client_app_id,
            private_label,
        } => {
            ensure!(
                !username.is_empty() && !password.is_empty() && !client_app_id.is_empty(),
                "missing CQG username, password or client application ID"
            );
            logon.user_name = Some(username.into());
            logon.password = Some(password.into());
            logon.one_time_password = one_time_password.map(str::to_owned);
            logon.client_app_id = Some(client_app_id.into());
            logon.private_label = private_label.map(str::to_owned);
        }
        Credentials::AccessToken(token) => {
            ensure!(!token.is_empty(), "missing CQG access token");
            logon.access_token = Some(token.into());
        }
    }
    Ok(ClientMsg {
        logon: Some(logon),
        ..Default::default()
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BaseTime(i64);

impl BaseTime {
    pub fn parse(value: &str) -> Result<Self> {
        if let Ok(time) = DateTime::parse_from_rfc3339(value) {
            return Ok(Self(time.timestamp_micros()));
        }
        // CQG documents the timezone-less ISO 8601 form as UTC.
        let time = NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
            .context("invalid CQG base time")?;
        Ok(Self(time.and_utc().timestamp_micros()))
    }

    pub fn timestamp_us(self, offset_ms: i64) -> Result<i64> {
        let timestamp = i128::from(self.0) + i128::from(offset_ms) * 1_000;
        i64::try_from(timestamp).context("CQG timestamp overflow")
    }

    pub fn offset_ms(self, timestamp_us: i64) -> i64 {
        let offset = i128::from(timestamp_us) - i128::from(self.0);
        // The difference of any two i64 values, divided by 1,000, fits in i64.
        offset.div_euclid(1_000) as i64
    }
}

pub struct LogonSession {
    pub base_time: BaseTime,
    pub server_time_us: i64,
    pub server_protocol_minor: u32,
    pub inactivity_timeout_minutes: Option<u32>,
    pub session_token: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogonRejected(pub u32);

impl fmt::Display for LogonRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CQG logon rejected with code {}", self.0)
    }
}

impl std::error::Error for LogonRejected {}

pub fn parse_logon_result(result: &LogonResult) -> Result<LogonSession> {
    if result.result_code != user_session_2::logon_result::ResultCode::Success as u32 {
        return Err(LogonRejected(result.result_code).into());
    }
    ensure!(
        result.protocol_version_major == PROTOCOL_MAJOR
            && result.protocol_version_minor >= PROTOCOL_MINOR,
        "unsupported CQG server protocol {}.{}",
        result.protocol_version_major,
        result.protocol_version_minor
    );
    let base_time = BaseTime::parse(&result.base_time)?;
    Ok(LogonSession {
        base_time,
        server_time_us: base_time.timestamp_us(result.server_time)?,
        server_protocol_minor: result.protocol_version_minor,
        inactivity_timeout_minutes: result.inactivity_timeout,
        session_token: result.session_token.clone(),
    })
}

impl fmt::Debug for LogonSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogonSession")
            .field("base_time", &self.base_time)
            .field("server_time_us", &self.server_time_us)
            .field("server_protocol_minor", &self.server_protocol_minor)
            .field(
                "inactivity_timeout_minutes",
                &self.inactivity_timeout_minutes,
            )
            .finish_non_exhaustive()
    }
}

pub fn pong(ping: &Ping, base_time: BaseTime, now_us: i64) -> ClientMsg {
    ClientMsg {
        pong: Some(Pong {
            token: ping.token.clone(),
            ping_utc_time: ping.ping_utc_time,
            pong_utc_time: base_time.offset_ms(now_us),
        }),
        ..Default::default()
    }
}

pub fn logoff() -> ClientMsg {
    ClientMsg {
        logoff: Some(Logoff::default()),
        ..Default::default()
    }
}

pub struct LoggedOffNotice {
    pub reason: u32,
    pub forced_reason: Option<u32>,
    pub redirect_url: Option<String>,
}

impl From<&user_session_2::LoggedOff> for LoggedOffNotice {
    fn from(message: &user_session_2::LoggedOff) -> Self {
        Self {
            reason: message.logoff_reason,
            forced_reason: message.forced_logoff_reason,
            redirect_url: message.redirect_url.clone(),
        }
    }
}

/// Converts protobuf UTC time to Unix microseconds, dropping sub-microsecond precision.
pub fn timestamp_us(timestamp: &Timestamp) -> Result<i64> {
    ensure!(
        (-62_135_596_800..=253_402_300_799).contains(&timestamp.seconds)
            && (0..1_000_000_000).contains(&timestamp.nanos),
        "invalid protobuf Timestamp"
    );
    Ok(timestamp.seconds * 1_000_000 + i64::from(timestamp.nanos / 1_000))
}

pub const LIMITS_ID: u32 = 2;

pub fn limits_request() -> InformationRequest {
    InformationRequest {
        id: LIMITS_ID,
        subscribe: Some(true),
        api_limit_request: Some(ApiLimitRequest::default()),
        ..Default::default()
    }
}

pub(crate) struct Heartbeat {
    next_ping: Instant,
    interval: Duration,
    pending: Option<(String, i64, Instant)>,
}

impl Heartbeat {
    pub(crate) fn new(login: &LogonSession, now: Instant) -> Self {
        let interval = Duration::from_secs(
            login
                .inactivity_timeout_minutes
                .filter(|&minutes| minutes > 0)
                .map_or(20, |minutes| (u64::from(minutes) * 60 / 3).min(20)),
        );
        Self {
            next_ping: now + interval,
            interval,
            pending: None,
        }
    }

    pub(crate) fn on_frame(
        &mut self,
        frame: &ServerMsg,
        base_time: BaseTime,
        now_us: i64,
    ) -> Result<Option<ClientMsg>, RestartRequired> {
        if frame.logged_off.is_some() {
            return Err(RestartRequired("logged off by server"));
        }
        if let Some(pong) = &frame.pong {
            if self.pending.as_ref().is_some_and(|(token, sent, _)| {
                pong.token.as_ref() == Some(token) && pong.ping_utc_time == *sent
            }) {
                self.pending = None;
            }
        }
        Ok(frame
            .ping
            .as_ref()
            .map(|ping| self::pong(ping, base_time, now_us)))
    }

    pub(crate) fn tick(
        &mut self,
        base_time: BaseTime,
        now: Instant,
        now_us: i64,
    ) -> Result<Option<ClientMsg>, RestartRequired> {
        if let Some((_, _, deadline)) = &self.pending {
            if now >= *deadline {
                return Err(RestartRequired("application Pong timed out"));
            }
            return Ok(None);
        }
        if now < self.next_ping {
            return Ok(None);
        }
        self.next_ping = now + self.interval;
        let token = now_us.to_string();
        let sent = base_time.offset_ms(now_us);
        self.pending = Some((token.clone(), sent, now + CONTROL_TIMEOUT));
        Ok(Some(ClientMsg {
            ping: Some(Ping {
                token: Some(token),
                ping_utc_time: sent,
            }),
            ..Default::default()
        }))
    }
}
