//! The `emt_engine` process: SDK calls, their results and the account's events
//! on iceoryx2, all from one login.

use super::account_stream::AccountStream;
use super::engine_config::EngineConfig;
use super::ipc::{Services, ORDER_REQS, ORDER_RESPS, QUERY_REQS, QUERY_RESPS};
use super::msg::{Kind, Reply, Request, MAX_CLIENT_QUERY};
use super::process;
use super::trade_native::{TradeApi, TradeConfig};
use anyhow::{ensure, Context, Result};
use std::ffi::CString;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// Loads the SDK, logs in and binds the calling thread.
fn login(config: &EngineConfig, allow_orders: bool) -> Result<TradeApi> {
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
    let pause = Duration::from_secs(config.query_seconds);
    let mut account = AccountStream::new(&services, pause)?;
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
                Ok(request) if request.kind.is_query() && request.request_id > MAX_CLIENT_QUERY => {
                    Some(request.refuse("query ID above the client range")?)
                }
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
                Kind::OnOrderEvent | Kind::OnTradeEvent | Kind::OnCancelOrderError => {
                    account.publish(event)?
                }
                kind if kind.is_query() && reply.request_id > MAX_CLIENT_QUERY => {
                    account.on_query(event, &reply, &mut log)?
                }
                kind if kind.is_query() => {
                    query_replies.send_copy(event)?;
                }
                Kind::OnConnected | Kind::OnDisconnected => {
                    log(&format!("{:?}", reply.kind));
                    account.set_connected(reply.kind == Kind::OnConnected)?;
                }
                Kind::OnError => log(&format!("OnError {}", { reply.error.error_id })),
                _ => {}
            }
        }
        account.poll(&api, &mut log)?;
        if idle {
            process::idle(config.cpu.is_some());
        }
    }
    Ok(())
}
