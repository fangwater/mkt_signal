//! `account_pubs/emt_pm`: the account's orders, trades, funds and positions as
//! `emt_engine` receives them on its login.
//!
//! The SDK replays the day after every login, so a restart loses nothing.

use super::ipc::{Outlet, Services, ACCOUNT_PUBS};
use super::msg::{page_request, Kind, Next, Reply, Request, MAX_CLIENT_QUERY, REPLY_LEN};
use super::sdk::{SdkStruct, EMTRI};
use super::trade_native::TradeApi;
use anyhow::Result;
use std::time::{Duration, Instant};

const HEARTBEAT: Duration = Duration::from_secs(1);
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) struct AccountStream {
    outlet: Outlet<REPLY_LEN>,
    /// Numbers the messages, so that a subscriber notices a loss.
    number: i64,
    connected: bool,
    heartbeat: Instant,
    /// Between two rounds of queries.
    pause: Duration,
    /// Funds, then all pages of positions, then a pause.
    kind: Kind,
    reference: i64,
    /// The query in flight and when it was last heard of.
    request: Option<(i64, Instant)>,
    due: Instant,
    id: i64,
}
impl AccountStream {
    pub(super) fn new(services: &Services, pause: Duration) -> Result<Self> {
        let now = Instant::now();
        Ok(Self {
            outlet: services
                .replies(ACCOUNT_PUBS)?
                .publisher_builder()
                .create()?,
            number: 0,
            connected: true,
            heartbeat: now,
            pause,
            kind: Kind::QueryFund,
            reference: 0,
            request: None,
            due: now,
            id: MAX_CLIENT_QUERY,
        })
    }
    pub(super) fn publish(&mut self, mut payload: [u8; REPLY_LEN]) -> Result<()> {
        payload[8..16].copy_from_slice(&self.number.to_le_bytes());
        self.number += 1;
        self.outlet.send_copy(payload)?;
        Ok(())
    }
    pub(super) fn set_connected(&mut self, connected: bool) -> Result<()> {
        self.connected = connected;
        self.heartbeat = Instant::now();
        let status = Reply {
            kind: Kind::AccountStream,
            request_id: 0,
            last: true,
            error: EMTRI::zeroed(),
            body: &u32::from(connected).to_le_bytes(),
        };
        self.publish(status.to_payload()?)
    }
    fn restart(&mut self, due: Instant) {
        (self.kind, self.reference) = (Kind::QueryFund, 0);
        (self.request, self.due) = (None, due);
    }
    /// A reply to one of this stream's own queries.
    pub(super) fn on_query(
        &mut self,
        event: [u8; REPLY_LEN],
        reply: &Reply,
        log: &mut impl FnMut(&str),
    ) -> Result<()> {
        if self.request.is_none_or(|(id, _)| id != reply.request_id) {
            return Ok(()); // It had timed out.
        }
        let now = Instant::now();
        let next = if reply.error.error_id == 0 {
            self.publish(event)?;
            reply.next(self.reference)
        } else {
            Err(anyhow::anyhow!("error {}", { reply.error.error_id }))
        };
        match next {
            Ok(Next::Row) => self.request = Some((reply.request_id, now)),
            Ok(Next::Page(next)) => (self.request, self.reference) = (None, next),
            Ok(Next::End) if self.kind == Kind::QueryFund => {
                self.kind = Kind::QueryPositionByPage;
                (self.request, self.reference) = (None, 0);
            }
            Ok(Next::End) => self.restart(now + self.pause),
            Err(error) => {
                log(&format!("{:?}: {error:#}", self.kind));
                self.restart(now + self.pause);
            }
        }
        Ok(())
    }
    /// Sends the heartbeat and the next query when they are due.
    pub(super) fn poll(&mut self, api: &TradeApi, log: &mut impl FnMut(&str)) -> Result<()> {
        let now = Instant::now();
        if now >= self.heartbeat + HEARTBEAT {
            self.set_connected(self.connected)?;
        }
        if self
            .request
            .is_some_and(|(_, at)| now >= at + QUERY_TIMEOUT)
        {
            log(&format!("{:?} timed out", self.kind));
            self.restart(now);
        }
        if !self.connected || self.request.is_some() || now < self.due {
            return Ok(());
        }
        self.id = if self.id == i64::from(i32::MAX) {
            MAX_CLIENT_QUERY + 1
        } else {
            self.id + 1
        };
        self.request = Some((self.id, now));
        let page = page_request(self.reference);
        let query = Request {
            kind: self.kind,
            create_time_us: 0,
            request_id: self.id,
            body: if self.kind == Kind::QueryFund {
                &[]
            } else {
                page.as_bytes()
            },
        };
        if let Some(refusal) = api.call(&query)? {
            let code = Reply::parse(&refusal)?.error.error_id;
            log(&format!("{:?} refused: {code}", self.kind));
            self.restart(now + self.pause);
        }
        Ok(())
    }
}
