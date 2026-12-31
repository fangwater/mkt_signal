use crate::config::{LimitConstants, RestConstants};
use crate::order_event::OrderRequestEvent;
use account_common::ApiKey;
use anyhow::{anyhow, Result};
use hmac::{Hmac, Mac};
use log::{debug, info, warn};
use reqwest::{header::HeaderMap, Client};
use serde_json::Value;
use sha2::Sha256;
use std::net::IpAddr;
use std::time::{Duration, Instant};

type HmacSha256 = Hmac<Sha256>;
#[derive(Debug)]
struct IpClient {
    ip: IpAddr,
    client: Client,
    /// used weight for 1m window (if header missing we approximate)
    used_weight_1m: u32,
    window_started_at: Instant,
    cooldown_until: Option<Instant>,
    banned_until: Option<Instant>,
}

impl IpClient {
    fn reset_if_window_elapsed(&mut self, now: Instant) {
        if now.duration_since(self.window_started_at) >= Duration::from_secs(60) {
            self.used_weight_1m = 0;
            self.window_started_at = now;
        }
    }

    fn is_available(&self) -> bool {
        let now = Instant::now();
        if let Some(t) = self.cooldown_until {
            if now < t {
                return false;
            }
        }
        if let Some(t) = self.banned_until {
            if now < t {
                return false;
            }
        }
        true
    }
}

#[derive(Debug)]
struct AccountState {
    key: ApiKey,
    used_orders_1m: u32,
    window_started_at: Instant,
}

impl AccountState {
    fn reset_if_window_elapsed(&mut self, now: Instant) {
        if now.duration_since(self.window_started_at) >= Duration::from_secs(60) {
            self.used_orders_1m = 0;
            self.window_started_at = now;
        }
    }
}

pub struct Dispatcher {
    base_url_papi: String,
    base_url_fapi: String,
    base_url_dapi: String,
    base_url_sapi: String,
    ip_clients: Vec<IpClient>,
    binance_um_whitelist_ip: Option<IpAddr>,
    accounts: Vec<AccountState>,
}

fn hot_symbol(params: &[(String, String)]) -> String {
    params
        .iter()
        .find_map(|(key, value)| (key == "symbol").then_some(value.trim()))
        .filter(|v| !v.is_empty())
        .unwrap_or("-")
        .to_string()
}

fn binance_pm_action_error_body(evt: &OrderRequestEvent, status: u16, body: String) -> String {
    let is_order_action = matches!(evt.method.as_str(), "POST" | "PUT" | "DELETE")
        && matches!(
            evt.endpoint.as_str(),
            "/papi/v1/margin/order" | "/papi/v1/um/order" | "/papi/v1/um/conditional/order"
        );
    let unknown_server_result = status == 503
        && parse_top_level_error_msg(&body).is_some_and(|msg| {
            msg.eq_ignore_ascii_case("Unknown error, please check your request or try again later.")
        });
    if is_order_action && (status == 0 || unknown_server_result) {
        // The exchange may have accepted the action. Keep its local owner until
        // an order query or account-stream update establishes the actual state.
        serde_json::json!({
            "code": order_common::trade_error_code::ACTION_RESULT_UNKNOWN,
            "msg": body,
        })
        .to_string()
    } else {
        body
    }
}

fn build_signed_query(params: &[(String, String)], recv_window: &str, timestamp: &str) -> String {
    let mut ser = url::form_urlencoded::Serializer::new(String::with_capacity(
        params
            .iter()
            .map(|(key, value)| key.len() + value.len() + 2)
            .sum::<usize>()
            + recv_window.len()
            + timestamp.len()
            + 24,
    ));
    let mut inserted_recv_window = false;
    let mut inserted_timestamp = false;

    for (key, value) in params {
        let key = key.as_str();
        if !inserted_recv_window && key > "recvWindow" {
            ser.append_pair("recvWindow", recv_window);
            inserted_recv_window = true;
        }
        if !inserted_timestamp && key > "timestamp" {
            if !inserted_recv_window {
                ser.append_pair("recvWindow", recv_window);
                inserted_recv_window = true;
            }
            ser.append_pair("timestamp", timestamp);
            inserted_timestamp = true;
        }
        ser.append_pair(key, value);
    }

    if !inserted_recv_window {
        ser.append_pair("recvWindow", recv_window);
    }
    if !inserted_timestamp {
        ser.append_pair("timestamp", timestamp);
    }
    ser.finish()
}

fn signed_query_keys_for_log(params: &[(String, String)]) -> Vec<&str> {
    let mut keys = Vec::with_capacity(params.len() + 2);
    let mut inserted_recv_window = false;
    let mut inserted_timestamp = false;

    for (key, _) in params {
        let key = key.as_str();
        if !inserted_recv_window && key > "recvWindow" {
            keys.push("recvWindow");
            inserted_recv_window = true;
        }
        if !inserted_timestamp && key > "timestamp" {
            if !inserted_recv_window {
                keys.push("recvWindow");
                inserted_recv_window = true;
            }
            keys.push("timestamp");
            inserted_timestamp = true;
        }
        keys.push(key);
    }

    if !inserted_recv_window {
        keys.push("recvWindow");
    }
    if !inserted_timestamp {
        keys.push("timestamp");
    }
    keys
}

impl Dispatcher {
    pub fn new(
        local_ips: &[IpAddr],
        account_keys: &[ApiKey],
        binance_um_ip_whitelist_mode: bool,
        binance_um_whitelist_ip: Option<IpAddr>,
    ) -> Result<Self> {
        // Build clients per IP
        let mut ip_clients = Vec::new();
        for ip in local_ips {
            let builder = runtime_common::rest::client_builder()
                .local_address(*ip)
                .tcp_keepalive(Some(Duration::from_secs(30)))
                // Binance closes a connection after 60 s idle, which is also the
                // period of the snapshot queries: drop it before they can collide.
                .pool_idle_timeout(Duration::from_secs(30))
                .timeout(Duration::from_millis(RestConstants::TIMEOUT_MS));
            let client = builder.build()?;
            let now = Instant::now();
            ip_clients.push(IpClient {
                ip: *ip,
                client,
                used_weight_1m: 0,
                window_started_at: now,
                cooldown_until: None,
                banned_until: None,
            });
        }

        if account_keys.is_empty() {
            return Err(anyhow!("no API keys configured for dispatcher"));
        }
        let accounts = account_keys
            .iter()
            .cloned()
            .map(|key| AccountState {
                key,
                used_orders_1m: 0,
                window_started_at: Instant::now(),
            })
            .collect();

        let base_url_papi = std::env::var("BINANCE_PAPI_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| RestConstants::BINANCE_BASE_URL.to_string());
        let default_fapi_base_url = if binance_um_ip_whitelist_mode {
            RestConstants::BINANCE_FAPI_MM_BASE_URL
        } else {
            RestConstants::BINANCE_FAPI_BASE_URL
        };
        let base_url_fapi = std::env::var("BINANCE_FAPI_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| default_fapi_base_url.to_string());
        if binance_um_ip_whitelist_mode {
            info!(
                "binance UM IP whitelist mode enabled; Binance FAPI REST base_url={}",
                base_url_fapi
            );
        }
        if binance_um_ip_whitelist_mode {
            let whitelist_ip = binance_um_whitelist_ip
                .ok_or_else(|| anyhow!("BINANCE_UM_IP_WHITELIST_MODE=on requires Binance UM whitelist IP for REST dispatch"))?;
            if !ip_clients.iter().any(|client| client.ip == whitelist_ip) {
                return Err(anyhow!(
                    "Binance UM whitelist IP {} is not present in dispatcher local IP clients",
                    whitelist_ip
                ));
            }
            info!(
                "binance UM IP whitelist mode enabled; Binance FAPI REST dispatch pinned to local_ip={}",
                whitelist_ip
            );
        }
        let base_url_sapi = std::env::var("BINANCE_SAPI_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| RestConstants::BINANCE_SAPI_BASE_URL.to_string());
        let base_url_dapi = std::env::var("BINANCE_DAPI_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| RestConstants::BINANCE_DAPI_BASE_URL.to_string());

        Ok(Self {
            base_url_papi,
            base_url_fapi,
            base_url_dapi,
            base_url_sapi,
            ip_clients,
            binance_um_whitelist_ip,
            accounts,
        })
    }

    fn refresh_limit_windows(&mut self) {
        let now = Instant::now();
        for client in &mut self.ip_clients {
            client.reset_if_window_elapsed(now);
        }
        for account in &mut self.accounts {
            account.reset_if_window_elapsed(now);
        }
    }

    fn select_ip(&self, req_weight: u32) -> Option<usize> {
        let limit = LimitConstants::IP_WEIGHT_PER_MIN;
        let mut best: Option<(usize, f32)> = None; // index, score (remaining ratio)
        for (i, c) in self.ip_clients.iter().enumerate() {
            if !c.is_available() {
                continue;
            }
            let used = c.used_weight_1m as f32;
            if used + req_weight as f32 > limit as f32 {
                continue;
            }
            let rem_ratio =
                ((limit as f32 - used - req_weight as f32) / limit as f32).clamp(-1.0, 1.0);
            if best.map(|(_, s)| rem_ratio > s).unwrap_or(true) {
                best = Some((i, rem_ratio));
            }
        }
        best.map(|(i, _)| i)
    }

    fn select_specific_ip(&self, ip: IpAddr, req_weight: u32) -> Option<usize> {
        let idx = self.ip_clients.iter().position(|client| client.ip == ip)?;
        let client = &self.ip_clients[idx];
        if !client.is_available() {
            return None;
        }
        if client.used_weight_1m.saturating_add(req_weight) > LimitConstants::IP_WEIGHT_PER_MIN {
            return None;
        }
        Some(idx)
    }

    fn select_account(&self, hint: Option<&str>, enforce_order_limit: bool) -> Option<usize> {
        if let Some(h) = hint {
            let idx = self.accounts.iter().position(|a| a.key.name == h)?;
            if enforce_order_limit
                && self.accounts[idx].used_orders_1m >= LimitConstants::ACCOUNT_PER_MIN
            {
                return None;
            }
            return Some(idx);
        }
        if !enforce_order_limit {
            return (!self.accounts.is_empty()).then_some(0);
        }
        let limit = LimitConstants::ACCOUNT_PER_MIN;
        let mut best: Option<(usize, f32)> = None; // index, score
        for (i, a) in self.accounts.iter().enumerate() {
            let used = a.used_orders_1m as f32;
            if used >= limit as f32 {
                continue;
            }
            let rem_ratio = ((limit as f32 - used) / limit as f32).clamp(-1.0, 1.0);
            if best.map(|(_, s)| rem_ratio > s).unwrap_or(true) {
                best = Some((i, rem_ratio));
            }
        }
        best.map(|(i, _)| i)
    }

    fn handle_limit_status(&mut self, ip_idx: usize, status: u16) {
        let ip = self.ip_clients[ip_idx].ip;
        match status {
            429 => {
                self.ip_clients[ip_idx].cooldown_until =
                    Some(Instant::now() + Duration::from_millis(LimitConstants::COOLDOWN_MS_429));
                warn!(
                    "trade_engine REST 429 on IP {}; cooling down endpoint without global shutdown cooldown_ms={}",
                    ip, LimitConstants::COOLDOWN_MS_429
                );
            }
            418 => {
                self.ip_clients[ip_idx].banned_until = Some(
                    Instant::now() + Duration::from_millis(LimitConstants::BAN_BACKOFF_MS_418),
                );
                warn!(
                    "trade_engine REST 418 on IP {}; backing off endpoint without global shutdown cooldown_ms={}",
                    ip, LimitConstants::BAN_BACKOFF_MS_418
                );
            }
            _ => {}
        }
    }

    pub async fn dispatch(&mut self, evt: OrderRequestEvent) -> Result<DispatchResponse> {
        self.refresh_limit_windows();
        let fapi_whitelist_ip = evt
            .endpoint
            .starts_with("/fapi/")
            .then_some(self.binance_um_whitelist_ip)
            .flatten();
        let ip_idx = if let Some(ip) = fapi_whitelist_ip {
            self.select_specific_ip(ip, evt.weight()).ok_or_else(|| {
                anyhow!(
                    "no available Binance UM whitelist IP client {} (cooldown/banned/saturated)",
                    ip
                )
            })?
        } else {
            self.select_ip(evt.weight()).ok_or_else(|| {
                anyhow!("no available IP client (cooldown/banned or all saturated)")
            })?
        };
        let acc_idx = self
            .select_account(evt.account.as_deref(), evt.counts_toward_order_limit)
            .ok_or_else(|| anyhow!("no available account key (all saturated)"))?;

        let ip = self.ip_clients[ip_idx].ip;
        // clone required account values to avoid borrow issues across mutation
        let account_name = self.accounts[acc_idx].key.name.clone();
        let api_key_value = self.accounts[acc_idx].key.key.clone();
        let secret_value = self.accounts[acc_idx].key.secret.clone();
        let api_key_trimmed = api_key_value.trim();
        debug!(
            "using account {}, api key length={}, secret length={}",
            account_name,
            api_key_trimmed.len(),
            secret_value.len()
        );
        debug!("dispatch select: ip={}, account={}", ip, account_name);

        // Warn when approaching limits
        let warn_ratio = LimitConstants::WARN_RATIO;
        let ip_used = self.ip_clients[ip_idx].used_weight_1m;
        let ip_limit = LimitConstants::IP_WEIGHT_PER_MIN;
        if (ip_used as f32) / (ip_limit as f32) > warn_ratio {
            warn!(
                "IP {} used_weight ~{}/{} > {}%",
                ip,
                ip_used,
                ip_limit,
                (warn_ratio * 100.0) as u32
            );
        }
        if evt.counts_toward_order_limit {
            let acc_used = self.accounts[acc_idx].used_orders_1m;
            let acc_limit = LimitConstants::ACCOUNT_PER_MIN;
            if (acc_used as f32) / (acc_limit as f32) > warn_ratio {
                warn!(
                    "Account {} order_count ~{}/{} > {}%",
                    account_name,
                    acc_used,
                    acc_limit,
                    (warn_ratio * 100.0) as u32
                );
            }
        }

        let base_url = if evt.endpoint.starts_with("/fapi/") {
            &self.base_url_fapi
        } else if evt.endpoint.starts_with("/dapi/") {
            &self.base_url_dapi
        } else if evt.endpoint.starts_with("/api/") || evt.endpoint.starts_with("/sapi/") {
            &self.base_url_sapi
        } else {
            &self.base_url_papi
        };
        let url = format!("{}{}", base_url, evt.endpoint);
        let recv_window_ms = evt
            .recv_window_ms
            .unwrap_or(RestConstants::RECV_WINDOW_MS)
            .clamp(1, RestConstants::MAX_RECV_WINDOW_MS);
        let recv_window = recv_window_ms.to_string();
        let ts = chrono::Utc::now().timestamp_millis();
        let ts = ts.to_string();
        let query = build_signed_query(&evt.params, &recv_window, &ts);
        let req_type = evt.req_type.as_deref().unwrap_or("unknown");
        let symbol = hot_symbol(&evt.params);
        debug!(
            "rest dispatch start: req_type={} req_id={:?} method={} endpoint={} account={} ip={} symbol={} weight={} counts_toward_order_limit={} qs_keys={:?}",
            req_type,
            evt.req_id,
            evt.method,
            evt.endpoint,
            account_name,
            ip,
            symbol,
            evt.weight(),
            evt.counts_toward_order_limit,
            signed_query_keys_for_log(&evt.params)
        );

        // HMAC-SHA256 signature
        let mut mac = HmacSha256::new_from_slice(secret_value.as_bytes())
            .map_err(|_| anyhow!("invalid secret for account {}", account_name))?;
        mac.update(query.as_bytes());
        let sig = hex::encode(mac.finalize().into_bytes());

        let mut full_url = String::with_capacity(url.len() + query.len() + sig.len() + 12);
        full_url.push_str(&url);
        full_url.push('?');
        full_url.push_str(&query);
        full_url.push_str("&signature=");
        full_url.push_str(&sig);
        let client = &self.ip_clients[ip_idx].client;

        let request_builder = match evt.method.as_str() {
            "POST" => client.post(&full_url),
            "PUT" => client.put(&full_url),
            "DELETE" => client.delete(&full_url),
            "GET" => client.get(&full_url),
            other => return Err(anyhow!("unsupported method: {}", other)),
        };

        let request = request_builder.header("X-MBX-APIKEY", api_key_trimmed);
        let resp = runtime_common::hot_core::offload(async move {
            let response = request.send().await?;
            let status = response.status();
            let headers = response.headers().clone();
            Ok::<_, reqwest::Error>((status, headers, response.text().await))
        })
        .await;

        match resp {
            Ok((status, headers, text)) => {
                let (ip_used_1m, acc_used_1m) = self.update_limits_from_headers(
                    ip_idx,
                    acc_idx,
                    &headers,
                    evt.weight(),
                    evt.counts_toward_order_limit,
                );

                let text = match text {
                    Ok(text) => text,
                    Err(error) => {
                        let error = error.without_url();
                        warn!(
                            "rest dispatch response body error: req_type={} req_id={:?} endpoint={} status={} err={}",
                            req_type, evt.req_id, evt.endpoint, status.as_u16(), error
                        );
                        return Ok(DispatchResponse {
                            status: 0,
                            body: binance_pm_action_error_body(
                                &evt,
                                0,
                                format!("response body error: {error}"),
                            ),
                            ip,
                            account: account_name,
                            ip_used_weight_1m: ip_used_1m,
                            order_count_1m: acc_used_1m,
                        });
                    }
                };
                let text = binance_pm_action_error_body(&evt, status.as_u16(), text);
                if is_duplicate_order_sent(status.as_u16(), &text) {
                    panic!(
                        "binance duplicate order detected: endpoint={} account={} ip={} req_id={:?} body={}",
                        evt.endpoint, account_name, ip, evt.req_id, text
                    );
                }
                let suppress_http_warn = should_suppress_http_error_log(status.as_u16(), &text);
                let top_level_code = parse_top_level_error_code(&text);
                let top_level_msg = parse_top_level_error_msg(&text);
                // 打印完整响应 JSON（调试模式）；4xx/5xx 同时以 warn 级别输出
                debug!("dispatch response body (raw): {}", text);
                if !status.is_success()
                    && (status.as_u16() == 403
                        || status.as_u16() == 418
                        || status.as_u16() == 429
                        || !suppress_http_warn)
                {
                    warn!(
                            "rest dispatch error: req_type={} req_id={:?} method={} endpoint={} account={} ip={} symbol={} status={} code={:?} msg={:?} ip_used_weight_1m={:?} order_count_1m={:?}",
                            req_type,
                            evt.req_id,
                            evt.method,
                            evt.endpoint,
                            account_name,
                            ip,
                            symbol,
                            status.as_u16(),
                            top_level_code,
                            top_level_msg,
                            ip_used_1m,
                            acc_used_1m
                        );
                }
                if !suppress_http_warn {
                    classify_http_and_log(status.as_u16(), &text);
                }
                debug!(
                    "dispatch response: status={}, ip_used_1m={:?}, acc_used_1m={:?}, body_len={}",
                    status.as_u16(),
                    ip_used_1m,
                    acc_used_1m,
                    text.len()
                );

                self.handle_limit_status(ip_idx, status.as_u16());
                // Build uniform response regardless of success or error
                Ok(DispatchResponse {
                    status: status.as_u16(),
                    body: text,
                    ip,
                    account: account_name,
                    ip_used_weight_1m: ip_used_1m,
                    order_count_1m: acc_used_1m,
                })
            }
            Err(e) => {
                let e = e.without_url();
                warn!(
                    "rest dispatch network error: req_type={} req_id={:?} method={} endpoint={} account={} ip={} symbol={} weight={} counts_toward_order_limit={} ip_used_weight_1m={} order_count_1m={} err={}",
                    req_type,
                    evt.req_id,
                    evt.method,
                    evt.endpoint,
                    account_name,
                    ip,
                    symbol,
                    evt.weight(),
                    evt.counts_toward_order_limit,
                    self.ip_clients[ip_idx].used_weight_1m,
                    self.accounts[acc_idx].used_orders_1m,
                    e
                );
                Ok(DispatchResponse {
                    status: 0,
                    body: binance_pm_action_error_body(&evt, 0, format!("request error: {e}")),
                    ip,
                    account: account_name,
                    ip_used_weight_1m: Some(self.ip_clients[ip_idx].used_weight_1m),
                    order_count_1m: Some(self.accounts[acc_idx].used_orders_1m),
                })
            }
        }
    }

    fn update_limits_from_headers(
        &mut self,
        ip_idx: usize,
        acc_idx: usize,
        headers: &HeaderMap,
        fallback_ip_weight: u32,
        fallback_increment_order_count: bool,
    ) -> (Option<u32>, Option<u32>) {
        self.refresh_limit_windows();
        // Headers are case-insensitive and stored lowercase in reqwest
        // Prefer the "-1m" variants when available
        let mut ip_used_generic: Option<u32> = None;
        let mut ip_used_1m: Option<u32> = None;
        let mut acc_used_generic: Option<u32> = None;
        let mut acc_used_1m: Option<u32> = None;

        for (k, v) in headers.iter() {
            let key = k.as_str();
            if key.starts_with("x-mbx-used-weight") {
                if let Ok(s) = v.to_str() {
                    debug!("resp header {}: {}", key, s);
                    if let Ok(n) = s.parse::<u32>() {
                        if key.contains("-1m") {
                            ip_used_1m = Some(n);
                        } else {
                            ip_used_generic = Some(n);
                        }
                    }
                }
            }
            if key.starts_with("x-mbx-order-count") {
                if let Ok(s) = v.to_str() {
                    debug!("resp header {}: {}", key, s);
                    if let Ok(n) = s.parse::<u32>() {
                        if key.contains("-1m") {
                            acc_used_1m = Some(n);
                        } else {
                            acc_used_generic = Some(n);
                        }
                    }
                }
            }
        }

        let ip_final = ip_used_1m.or(ip_used_generic);
        let acc_final = acc_used_1m.or(acc_used_generic);

        if let Some(x) = ip_final {
            self.ip_clients[ip_idx].used_weight_1m = x;
        } else {
            self.ip_clients[ip_idx].used_weight_1m = self.ip_clients[ip_idx]
                .used_weight_1m
                .saturating_add(fallback_ip_weight);
        }

        if let Some(x) = acc_final {
            self.accounts[acc_idx].used_orders_1m = x;
        } else if fallback_increment_order_count {
            self.accounts[acc_idx].used_orders_1m =
                self.accounts[acc_idx].used_orders_1m.saturating_add(1);
        }

        debug!(
            "limits from headers => used_weight_1m={:?} (generic={:?}), order_count_1m={:?} (generic={:?})",
            ip_used_1m, ip_used_generic, acc_used_1m, acc_used_generic
        );
        (ip_final, acc_final)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_common::{TradeEngineResponse, TradeEngineResponseMessage, TradeRequestType};
    use reqwest::header::{HeaderName, HeaderValue};
    use std::net::{IpAddr, Ipv4Addr};

    fn test_dispatcher() -> Dispatcher {
        Dispatcher::new(
            &[IpAddr::V4(Ipv4Addr::LOCALHOST)],
            &[ApiKey {
                name: "default".to_string(),
                key: "key".to_string(),
                secret: "secret".to_string(),
            }],
            false,
            None,
        )
        .expect("dispatcher")
    }

    fn test_dispatcher_multi_ip() -> Dispatcher {
        Dispatcher::new(
            &[
                IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
                IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
            ],
            &[ApiKey {
                name: "default".to_string(),
                key: "key".to_string(),
                secret: "secret".to_string(),
            }],
            false,
            None,
        )
        .expect("dispatcher")
    }

    async fn dispatch_pm_test_response(response: Option<&'static str>) -> DispatchResponse {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let n = socket.read(&mut request).await.unwrap();
            assert!(std::str::from_utf8(&request[..n])
                .unwrap()
                .starts_with("POST /papi/v1/margin/order?"));
            if let Some(response) = response {
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let mut dispatcher = test_dispatcher();
        dispatcher.base_url_papi = format!("http://{address}");
        let out = dispatcher
            .dispatch(OrderRequestEvent {
                req_type: Some("BinanceNewMarginOrder".into()),
                endpoint: "/papi/v1/margin/order".into(),
                method: "POST".into(),
                params: vec![("symbol".into(), "PARTIUSDT".into())],
                weight: Some(1),
                account: None,
                req_id: Some("42".into()),
                counts_toward_order_limit: true,
                recv_window_ms: None,
            })
            .await
            .unwrap();
        server.await.unwrap();
        out
    }

    #[tokio::test]
    async fn binance_pm_accepted_request_disconnect_requires_order_query() {
        let out = dispatch_pm_test_response(None).await;
        assert_eq!(out.status, 0);
        let code = parse_top_level_error_code(&out.body).unwrap();
        assert_eq!(code, order_common::trade_error_code::ACTION_RESULT_UNKNOWN);
        let response = TradeEngineResponseMessage::new(
            out.status,
            TradeRequestType::BinanceNewMarginOrder as u32,
            symbol_utils::Exchange::Binance as u32,
            42,
            code,
        );
        assert!(response.is_action_result_unknown());
        assert!(!response.is_request_success());
        assert!(!out.body.contains("signature="));
    }

    #[tokio::test]
    async fn binance_pm_truncated_success_response_requires_order_query() {
        let out = dispatch_pm_test_response(Some(
            "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{}",
        ))
        .await;
        assert_eq!(out.status, 0);
        assert_eq!(
            parse_top_level_error_code(&out.body),
            Some(order_common::trade_error_code::ACTION_RESULT_UNKNOWN)
        );
    }

    #[test]
    fn binance_pm_unknown_result_preserves_definite_rejections_and_queries() {
        let mut evt = OrderRequestEvent {
            req_type: Some("BinanceNewUMOrder".into()),
            endpoint: "/papi/v1/um/order".into(),
            method: "POST".into(),
            params: Vec::new(),
            weight: None,
            account: None,
            req_id: None,
            counts_toward_order_limit: true,
            recv_window_ms: None,
        };
        let unknown = r#"{"code":-1000,"msg":"Unknown error, please check your request or try again later."}"#;
        for method in ["POST", "PUT", "DELETE"] {
            evt.method = method.into();
            assert_eq!(
                parse_top_level_error_code(&binance_pm_action_error_body(
                    &evt,
                    503,
                    unknown.into()
                )),
                Some(order_common::trade_error_code::ACTION_RESULT_UNKNOWN)
            );
        }
        for (status, body) in [
            (400, r#"{"code":-2010,"msg":"New order rejected"}"#),
            (
                400,
                r#"{"code":-2027,"msg":"Exceeded maximum allowable position"}"#,
            ),
            (
                503,
                r#"{"code":-1008,"msg":"Request throttled by system-level protection."}"#,
            ),
            (503, r#"{"code":-1000,"msg":"Service Unavailable."}"#),
            (
                503,
                r#"{"code":-1001,"msg":"Internal error; unable to process your request. Please try again."}"#,
            ),
        ] {
            assert_eq!(
                binance_pm_action_error_body(&evt, status, body.into()),
                body
            );
        }
        evt.method = "GET".into();
        assert_eq!(
            binance_pm_action_error_body(&evt, 0, "request error".into()),
            "request error"
        );
        evt.method = "POST".into();
        evt.endpoint = "/papi/v1/um/leverage".into();
        assert_eq!(
            binance_pm_action_error_body(&evt, 0, "request error".into()),
            "request error"
        );
        evt.endpoint = "/fapi/v1/order".into();
        assert_eq!(
            binance_pm_action_error_body(&evt, 0, "request error".into()),
            "request error"
        );
    }

    #[test]
    fn signed_query_inserts_recv_window_and_timestamp_in_key_order() {
        let params = vec![
            ("newClientOrderId".to_string(), "42".to_string()),
            ("quantity".to_string(), "0.01".to_string()),
            ("symbol".to_string(), "BTCUSDT".to_string()),
            ("type".to_string(), "MARKET".to_string()),
        ];

        let query = build_signed_query(&params, "5000", "1710000000000");
        assert_eq!(
            query,
            "newClientOrderId=42&quantity=0.01&recvWindow=5000&symbol=BTCUSDT&timestamp=1710000000000&type=MARKET"
        );

        let snapshot_query = build_signed_query(&[], "15000", "1710000000000");
        assert_eq!(snapshot_query, "recvWindow=15000&timestamp=1710000000000");
    }

    #[test]
    fn refresh_limit_windows_resets_stale_state() {
        let mut dispatcher = test_dispatcher();
        dispatcher.ip_clients[0].used_weight_1m = 123;
        dispatcher.ip_clients[0].window_started_at = Instant::now() - Duration::from_secs(61);
        dispatcher.accounts[0].used_orders_1m = 456;
        dispatcher.accounts[0].window_started_at = Instant::now() - Duration::from_secs(61);

        dispatcher.refresh_limit_windows();

        assert_eq!(dispatcher.ip_clients[0].used_weight_1m, 0);
        assert_eq!(dispatcher.accounts[0].used_orders_1m, 0);
    }

    #[test]
    fn query_requests_do_not_increment_order_count_without_headers() {
        let mut dispatcher = test_dispatcher();
        dispatcher.accounts[0].used_orders_1m = 99;
        let headers = HeaderMap::new();

        let (_ip_used, acc_used) = dispatcher.update_limits_from_headers(0, 0, &headers, 1, false);

        assert_eq!(acc_used, None);
        assert_eq!(dispatcher.accounts[0].used_orders_1m, 99);
        assert_eq!(dispatcher.ip_clients[0].used_weight_1m, 1);
    }

    #[test]
    fn order_headers_override_local_counter() {
        let mut dispatcher = test_dispatcher();
        dispatcher.accounts[0].used_orders_1m = 99;
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("x-mbx-order-count-1m"),
            HeaderValue::from_static("12"),
        );

        let (_ip_used, acc_used) = dispatcher.update_limits_from_headers(0, 0, &headers, 1, true);

        assert_eq!(acc_used, Some(12));
        assert_eq!(dispatcher.accounts[0].used_orders_1m, 12);
    }

    #[test]
    fn fallback_uses_request_ip_weight_and_one_order_count() {
        let mut dispatcher = test_dispatcher();
        let headers = HeaderMap::new();

        dispatcher.update_limits_from_headers(0, 0, &headers, 0, true);
        assert_eq!(dispatcher.ip_clients[0].used_weight_1m, 0);
        assert_eq!(dispatcher.accounts[0].used_orders_1m, 1);

        dispatcher.update_limits_from_headers(0, 0, &headers, 5, true);
        assert_eq!(dispatcher.ip_clients[0].used_weight_1m, 5);
        assert_eq!(dispatcher.accounts[0].used_orders_1m, 2);
    }

    #[test]
    fn select_account_rejects_saturated_accounts_for_order_requests() {
        let mut dispatcher = test_dispatcher();
        dispatcher.accounts[0].used_orders_1m = LimitConstants::ACCOUNT_PER_MIN;

        assert_eq!(dispatcher.select_account(None, true), None);
        assert_eq!(dispatcher.select_account(None, false), Some(0));
    }

    #[test]
    fn detects_duplicate_order_sent_response() {
        assert!(is_duplicate_order_sent(
            400,
            r#"{"code":-2010,"msg":"Duplicate order sent."}"#
        ));
        assert!(!is_duplicate_order_sent(
            400,
            r#"{"code":-2010,"msg":"New order rejected"}"#
        ));
        assert!(!is_duplicate_order_sent(
            200,
            r#"{"code":-2010,"msg":"Duplicate order sent."}"#
        ));
    }

    #[test]
    fn single_ip_rate_limits_cool_for_five_minutes_without_shutdown() {
        for status in [429, 418] {
            let mut dispatcher = test_dispatcher();
            let before = Instant::now();

            dispatcher.handle_limit_status(0, status);

            let until = if status == 429 {
                dispatcher.ip_clients[0].cooldown_until.unwrap()
            } else {
                dispatcher.ip_clients[0].banned_until.unwrap()
            };
            assert!(until >= before + Duration::from_secs(300));
            assert!(until <= Instant::now() + Duration::from_secs(300));
            assert_eq!(dispatcher.select_ip(1), None);

            let expired = Instant::now() - Duration::from_secs(1);
            dispatcher.ip_clients[0].cooldown_until = Some(expired);
            dispatcher.ip_clients[0].banned_until = Some(expired);
            assert_eq!(dispatcher.select_ip(1), Some(0));
        }
    }

    #[test]
    fn multi_ip_rate_limits_only_cool_down_current_ip() {
        for status in [429, 418] {
            let mut dispatcher = test_dispatcher_multi_ip();

            dispatcher.handle_limit_status(0, status);

            assert!(!dispatcher.ip_clients[0].is_available());
            assert!(dispatcher.ip_clients[1].cooldown_until.is_none());
            assert!(dispatcher.ip_clients[1].banned_until.is_none());
            assert_eq!(dispatcher.select_ip(1), Some(1));
        }
    }
}

#[derive(Debug, Clone)]
pub struct DispatchResponse {
    pub status: u16,
    pub body: String,
    pub ip: IpAddr,
    pub account: String,
    pub ip_used_weight_1m: Option<u32>,
    pub order_count_1m: Option<u32>,
}

fn classify_http_and_log(status: u16, body: &str) {
    if status < 400 {
        return;
    }
    let bl = body.to_ascii_lowercase();
    let summary: String;
    let mut hint: String;

    match status {
        403 => {
            summary = "403 禁止：可能违反 WAF 限制".into();
            hint = "检查请求频率/白名单/风控策略".into();
        }
        418 => {
            summary = "418 已被封禁（此前 429 后继续访问）".into();
            hint = "立即停止请求并按照策略退避，等待解封".into();
        }
        429 => {
            summary = "429 访问频次超限（即将被封 IP）".into();
            hint = "已进入冷却窗口，降低速率或切换出口 IP".into();
        }
        503 => {
            summary = "503 服务不可用/未知结果".into();
            if bl.contains("unknown error, please check your request or try again later.") {
                hint = "请求已提交到业务核心但未获响应，结果未知：可能已执行或失败，需要后续确认"
                    .into();
            } else if bl.contains("service unavailable.") {
                hint = "服务暂不可用：本次请求失败，可稍后重试".into();
            } else if bl
                .contains("internal error; unable to process your request. please try again.")
            {
                hint = "服务端内部错误：本次请求失败，可选择立即重试".into();
            } else {
                hint = "通用 503：建议稍后重试或切换线路".into();
            }
        }
        401 => {
            summary = "401 未授权/权限不足".into();
            hint = "检查 API Key/Secret 是否正确、IP 白名单、接口域与路径是否匹配(PAPI/FAPI)、密钥是否具备该接口权限".into();
        }
        s if (400..500).contains(&s) => {
            summary = "4XX 客户端请求错误（内容/行为/格式）".into();
            hint = "检查参数、签名、权限与持仓模式等".into();
        }
        _ => {
            summary = "5XX 服务端问题".into();
            hint = "服务异常：建议稍后重试；如频繁出现可切换线路".into();
        }
    }

    if bl.contains("request occur unknown error.") {
        if !hint.is_empty() {
            hint.push('；');
        }
        hint.push_str("检测到 'Request occur unknown error.'，建议稍后重试");
    }

    warn!(
        "http classify: status={}, {}; 提示：{}",
        status, summary, hint
    );
}

fn parse_top_level_error_code(body: &str) -> Option<i32> {
    let v: Value = serde_json::from_str(body).ok()?;
    let code = v.get("code")?;
    if let Some(n) = code.as_i64() {
        return i32::try_from(n).ok();
    }
    if let Some(s) = code.as_str() {
        return s.parse::<i32>().ok();
    }
    None
}

fn parse_top_level_error_msg(body: &str) -> Option<String> {
    let v: Value = serde_json::from_str(body).ok()?;
    v.get("msg")
        .and_then(|msg| msg.as_str())
        .map(str::to_string)
}

fn is_duplicate_order_sent(status: u16, body: &str) -> bool {
    if status != 400 {
        return false;
    }
    matches!(
        parse_top_level_error_msg(body).as_deref(),
        Some("Duplicate order sent.")
    )
}

fn should_suppress_http_error_log(status: u16, body: &str) -> bool {
    if status != 400 {
        return false;
    }
    matches!(
        parse_top_level_error_code(body),
        Some(51006 | 51061 | 51169)
    )
}
