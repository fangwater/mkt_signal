//! Gate 空仓时 unified.assets 可能停止推送。此处只在面板写线程补查账户级快照。
//! 复用已有 Query IPC，固定 GET /unified/accounts?currency=USDT，不接入订单服务。
use anyhow::{ensure, Result};
use bytes::Bytes;
use iceoryx2::port::{publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use ipc_common::iceoryx_publisher::{
    QUERY_REQ_PAYLOAD, QUERY_RESP_PAYLOAD, QUERY_SUBSCRIBER_MAX_BUFFER_SIZE,
};
use order_common::{QueryEngineResponse, QueryEngineResponseMessage};
use runtime_common::ipc_service_name::build_service_name;
use trade_engine::query_request::{GenericQueryRequest, QueryRequestType};

const KIND: QueryRequestType = QueryRequestType::GateUnifiedUsdtAvailableSnapshot;
const PERIOD_MS: i64 = 20_000;
const TIMEOUT_MS: i64 = 5_000;

pub(super) struct Reading {
    pub ts: i64,
    pub equity: f64,
    pub mm: Option<f64>,
    pub available: Option<f64>,
    pub cover: Option<f64>,
}

fn decode(body: &str, now: i64) -> Option<Reading> {
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    // 只接受账户级多币种口径，不把 balances.USDT 或抵押折后余额当权益。
    if !matches!(v["mode"].as_str()?, "multi_currency" | "portfolio") {
        return None;
    }
    let ts = v["refresh_time"].as_i64()?;
    if ts <= 0 || ts > now || now - ts > super::MAX_AGE_MS {
        return None;
    }
    let number = |key: &str| {
        let x = &v[key];
        x.as_f64()
            .or_else(|| x.as_str()?.parse::<f64>().ok())
            .filter(|x| x.is_finite())
    };
    let equity = number("unified_account_total_equity").filter(|v| *v > 0.)?;
    let mm = number("total_maintenance_margin").filter(|x| *x >= 0.);
    let cover = mm
        .filter(|x| *x > 0.)
        .and_then(|m| number("total_margin_balance").map(|b| b / m))
        .filter(|r| r.is_finite());
    let available = match v["locked"].as_bool() {
        Some(false) => number("total_available_margin"),
        Some(true) => Some(0.),
        None => None,
    };
    Some(Reading {
        ts,
        equity,
        mm,
        available,
        cover,
    })
}

struct Ports {
    requests: Publisher<ipc::Service, [u8; QUERY_REQ_PAYLOAD], ()>,
    replies: Subscriber<ipc::Service, [u8; QUERY_RESP_PAYLOAD], ()>,
}
impl Ports {
    fn open() -> Result<Self> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let replies = node
            .service_builder(&ServiceName::new(&build_service_name("query_resps/gate"))?)
            .publish_subscribe::<[u8; QUERY_RESP_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open()?
            .subscriber_builder()
            .buffer_size(16)
            .create()?;
        let requests = node
            .service_builder(&ServiceName::new(&build_service_name("query_reqs/gate"))?)
            .publish_subscribe::<[u8; QUERY_REQ_PAYLOAD]>()
            .subscriber_max_buffer_size(QUERY_SUBSCRIBER_MAX_BUFFER_SIZE)
            .open()?
            .publisher_builder()
            .create()?;
        Ok(Self { requests, replies })
    }
    fn send(&self, us: i64) -> Result<()> {
        let bytes = request(us);
        let mut payload = [0; QUERY_REQ_PAYLOAD];
        ensure!(bytes.len() <= payload.len(), "oversized equity query");
        payload[..bytes.len()].copy_from_slice(&bytes);
        ensure!(
            self.requests.loan_uninit()?.write_payload(payload).send()? == 1,
            "Gate query channel unavailable"
        );
        Ok(())
    }
    fn read(&self, id: i64, now: i64) -> Result<Option<Reading>> {
        for _ in 0..16 {
            let Some(sample) = self.replies.receive()? else {
                break;
            };
            let msg = QueryEngineResponseMessage::from_payload(sample.payload())?;
            if msg.req_type() == KIND as u32 && msg.client_query_id() == id {
                return Ok(decode(&msg.body_text_lossy_trimmed(), now));
            }
        }
        Ok(None)
    }
}
fn request(us: i64) -> Bytes {
    GenericQueryRequest::create(KIND, us, -us, Bytes::from_static(b"currency=USDT")).to_bytes()
}

/// 每次最多一项查询。在收到响应或超时后释放连接，空闲时不接收其他查询回报。
#[derive(Default)]
pub(super) struct Poll {
    pending: Option<(i64, Ports)>,
    next_ms: i64,
}
impl Poll {
    pub fn tick(&mut self, us: i64, ws_ms: Option<i64>) -> Option<Reading> {
        let now = us / 1000;
        if let Some((sent, ports)) = self.pending.take() {
            if (0..=TIMEOUT_MS).contains(&(now - sent / 1000)) {
                match ports.read(-sent, now) {
                    Ok(None) => {
                        self.pending = Some((sent, ports));
                        return None;
                    }
                    Ok(r) => return r,
                    Err(_) => return None,
                }
            }
        }
        if now >= self.next_ms
            && !ws_ms.is_some_and(|t| (0..30_000).contains(&now.saturating_sub(t)))
        {
            self.next_ms = now + PERIOD_MS;
            if let Ok(ports) = Ports::open() {
                if ports.send(us).is_ok() {
                    self.pending = Some((us, ports));
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trade_engine::query_request::QueryRequestMsg;
    #[test]
    fn only_usdt_account_read_with_independent_id() {
        let q = QueryRequestMsg::parse(&request(123456)).unwrap();
        assert_eq!(q.req_type as u32, KIND as u32);
        assert_eq!(q.client_query_id, -123456);
        assert_eq!(q.params.as_ref(), b"currency=USDT");
    }
    #[test]
    fn gate_refresh_clock_and_margin_are_independent() {
        let mut v = serde_json::json!({"mode":"multi_currency","locked":false,"refresh_time":80000,
            "unified_account_total_equity":"2023.12","total_margin_balance":"2000",
            "total_maintenance_margin":"20","total_available_margin":"1789.01"});
        let r = decode(&v.to_string(), 90000).unwrap();
        assert_eq!(
            (r.equity, r.mm, r.cover, r.available),
            (2023.12, Some(20.), Some(100.), Some(1789.01))
        );
        assert!(decode(&v.to_string(), 79999).is_none());
        assert!(decode(&v.to_string(), 140001).is_none());
        v["locked"] = true.into();
        v["total_maintenance_margin"] = 0.into();
        let r = decode(&v.to_string(), 90000).unwrap();
        assert_eq!((r.available, r.cover), (Some(0.), None));
        v["mode"] = "single_currency".into();
        assert!(decode(&v.to_string(), 90000).is_none());
        v["mode"] = "portfolio".into();
        v["unified_account_total_equity"] = "NaN".into();
        assert!(decode(&v.to_string(), 90000).is_none());
        assert!(decode("{}", 90000).is_none());
    }
}
