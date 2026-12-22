//! The `emt_engine` process: SDK calls and their results on iceoryx2.
//!
//! Orders, trades and positions reach `pre_trade` through
//! `emt_account_monitor`; this login's own callbacks of them are ignored.

use super::engine_config::EngineConfig;
use super::ipc::{Services, ORDER_REQS, ORDER_RESPS, QUERY_REQS, QUERY_RESPS};
use super::msg::{Kind, Reply, Request};
use super::process;
use super::trade_native::{TradeApi, TradeConfig};
use anyhow::{ensure, Context, Result};
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, Ordering};

/// Loads the SDK, logs in and binds the calling thread.
pub(super) fn login(config: &EngineConfig, allow_orders: bool) -> Result<TradeApi> {
    let secret = |name: &str| -> Result<CString> {
        let value = std::env::var(name).with_context(|| format!("{name} is not set"))?;
        CString::new(value).with_context(|| format!("{name} contains a NUL byte"))
    };
    let (user, password) = (secret(&config.user_env)?, secret(&config.password_env)?);
    let trade = TradeConfig {
        sdk_library: config.sdk_library.clone(),
        log_dir: config.log_dir.clone(),
        gateway: config.gateway,
        local_ip: config.local_ip,
        client: config.client,
        udp: config.udp,
        event_capacity: config.event_capacity,
        allow_orders,
    };
    let mut api = TradeApi::new(&trade)?;
    api.login(&trade, &user, &password)?;
    if let Some(cpu) = config.cpu {
        process::pin(cpu)?;
    }
    Ok(api)
}

/// Logs in and serves requests until `stop` is set. Read-only unless `execute`
/// is set. Leaves orders alone on exit.
pub fn run(
    config: &EngineConfig,
    namespace: &str,
    execute: bool,
    stop: &AtomicBool,
    mut log: impl FnMut(&str),
) -> Result<()> {
    config.validate()?;
    let services = Services::new("emt_engine", namespace)?;
    let order_replies = services
        .replies(ORDER_RESPS)?
        .publisher_builder()
        .create()?;
    let query_replies = services
        .replies(QUERY_RESPS)?
        .publisher_builder()
        .create()?;
    let api = login(config, execute)?;
    // Only now, so that nothing sent before the login is executed.
    let orders = services
        .requests(ORDER_REQS)?
        .subscriber_builder()
        .create()?;
    let queries = services
        .requests(QUERY_REQS)?
        .subscriber_builder()
        .create()?;
    log(if execute {
        "logged in; accepting orders"
    } else {
        "logged in; read-only, orders and cancels are refused"
    });
    while !stop.load(Ordering::Acquire) {
        let mut idle = true;
        ensure!(!api.lost_events(), "SDK callbacks were lost; restart");
        for (inlet, outlet) in [(&orders, &order_replies), (&queries, &query_replies)] {
            let Some(sample) = inlet.receive()? else {
                continue;
            };
            idle = false;
            let reply = match Request::parse(sample.payload()) {
                Ok(request) => api.call(&request)?,
                Err(error) => {
                    log(&format!("request dropped: {error:#}"));
                    None
                }
            };
            if let Some(reply) = reply {
                outlet.send_copy(reply)?;
            }
        }
        if let Ok(event) = api.events.try_recv() {
            idle = false;
            let reply = Reply::parse(&event)?;
            match reply.kind {
                kind if kind.is_query() => {
                    query_replies.send_copy(event)?;
                }
                Kind::OnConnected | Kind::OnDisconnected | Kind::OnError => {
                    log(&format!("{:?} {}", reply.kind, { reply.error.error_id }))
                }
                _ => {}
            }
        }
        if idle {
            process::idle(config.cpu.is_some());
        }
    }
    Ok(())
}
