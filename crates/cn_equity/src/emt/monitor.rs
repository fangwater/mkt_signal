//! The `emt_account_monitor` process: the account's orders, trades, funds and
//! positions on `account_pubs/emt_pm`, from a read-only login of its own.
//!
//! The SDK replays the day after every login, so a restart loses nothing.

use super::engine::login;
use super::engine_config::MonitorConfig;
use super::ipc::{Services, ACCOUNT_PUBS};
use super::msg::{page_request, Kind, Next, Reply, Request, REPLY_LEN};
use super::process;
use super::sdk::{SdkStruct, EMTRI};
use anyhow::{ensure, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub const HEARTBEAT: Duration = Duration::from_secs(1);
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

pub fn run(
    config: &MonitorConfig,
    namespace: &str,
    stop: &AtomicBool,
    mut log: impl FnMut(&str),
) -> Result<()> {
    config.validate()?;
    let outlet = Services::new("emt_account_monitor", namespace)?
        .replies(ACCOUNT_PUBS)?
        .publisher_builder()
        .create()?;
    let mut number = 0i64;
    let mut publish = |mut payload: [u8; REPLY_LEN]| -> Result<()> {
        payload[8..16].copy_from_slice(&number.to_le_bytes());
        number += 1;
        outlet.send_copy(payload)?;
        Ok(())
    };
    let api = login(&config.session, false)?;
    log("logged in; read-only");
    let pause = Duration::from_secs(config.query_seconds);
    let mut connected = true;
    let mut heartbeat = Instant::now();
    // Funds, then all pages of positions, then a pause.
    let (mut kind, mut reference) = (Kind::QueryFund, 0);
    let (mut request, mut due, mut id) = (None, Instant::now(), 0);
    while !stop.load(Ordering::Acquire) {
        ensure!(!api.lost_events(), "SDK callbacks were lost; restart");
        let mut idle = true;
        while let Ok(event) = api.events.try_recv() {
            idle = false;
            let reply = Reply::parse(&event)?;
            match reply.kind {
                Kind::OnOrderEvent | Kind::OnTradeEvent | Kind::OnCancelOrderError => {
                    publish(event)?
                }
                Kind::OnConnected | Kind::OnDisconnected => {
                    log(&format!("{:?}", reply.kind));
                    connected = reply.kind == Kind::OnConnected;
                    heartbeat = Instant::now();
                    publish(status(connected)?)?;
                }
                Kind::OnError => log(&format!("OnError {}", { reply.error.error_id })),
                _ if request.is_some_and(|(sent, _)| sent == reply.request_id) => {
                    let now = Instant::now();
                    let next = if reply.error.error_id == 0 {
                        publish(event)?;
                        reply.next(reference)
                    } else {
                        Err(anyhow::anyhow!("error {}", { reply.error.error_id }))
                    };
                    (request, reference) = match next {
                        Ok(Next::Row) => (Some((reply.request_id, now)), reference),
                        Ok(Next::Page(next)) => (None, next),
                        Ok(Next::End) if kind == Kind::QueryFund => {
                            kind = Kind::QueryPositionByPage;
                            (None, 0)
                        }
                        end => {
                            if let Err(error) = end {
                                log(&format!("{kind:?}: {error:#}"));
                            }
                            (kind, due) = (Kind::QueryFund, now + pause);
                            (None, 0)
                        }
                    };
                }
                _ => {}
            }
        }
        let now = Instant::now();
        if now >= heartbeat + HEARTBEAT {
            heartbeat = now;
            publish(status(connected)?)?;
        }
        if request.is_some_and(|(_, heard)| now >= heard + QUERY_TIMEOUT) {
            log(&format!("{kind:?} timed out"));
            (request, kind, reference) = (None, Kind::QueryFund, 0);
        }
        if connected && request.is_none() && now >= due {
            id = if id == i64::from(i32::MAX) { 1 } else { id + 1 };
            request = Some((id, now));
            let page = page_request(reference);
            let query = Request {
                kind,
                create_time_us: 0,
                request_id: id,
                body: if kind == Kind::QueryFund {
                    &[]
                } else {
                    page.as_bytes()
                },
            };
            if let Some(refusal) = api.call(&query)? {
                let code = Reply::parse(&refusal)?.error.error_id;
                log(&format!("{kind:?} refused: {code}"));
                (request, kind, reference) = (None, Kind::QueryFund, 0);
                due = now + pause;
            }
        }
        if idle {
            process::idle(config.session.cpu.is_some());
        }
    }
    Ok(())
}
fn status(connected: bool) -> Result<[u8; REPLY_LEN]> {
    Reply {
        kind: Kind::AccountStream,
        request_id: 0,
        last: true,
        error: EMTRI::zeroed(),
        body: &u32::from(connected).to_le_bytes(),
    }
    .to_payload()
}
