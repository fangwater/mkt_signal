//! 限时试跑的被动测时。沿用定价已经读取的时钟和 tf_mkt 直方图。
//! 每个进程启动时分配固定容量，退出后才计算分位数，统计结果不参与交易。
use mkt_signal::tf_mkt::{
    app::Venue,
    msg::{TfMsg, KIND_QUOTE, KIND_TRADE, VERSION},
    stats::Hist,
};
use serde_json::{json, Value};

#[derive(Default)]
struct Feed {
    invalid_times: u64,
    inner: Hist,
    network: Hist,
    match_recv: Hist,
    processing: Hist,
    ipc: Hist,
    visible: Hist,
}

impl Feed {
    fn observe(&mut self, m: &TfMsg, now: i64) {
        if m.match_us <= 0
            || m.send_us <= 0
            || m.recv_us <= 0
            || m.publish_us < m.recv_us
            || now < m.publish_us
            || m.recv_us < m.match_us
            || m.recv_us < m.send_us
        {
            self.invalid_times += 1;
            return;
        }
        // 交易所的两个时间戳可能同毫秒或逆序。保留原始差值及负数计数。
        self.inner.add(m.send_us - m.match_us);
        self.network.add(m.recv_us - m.send_us);
        self.match_recv.add(m.recv_us - m.match_us);
        self.processing.add(m.publish_us - m.recv_us);
        self.ipc.add(now - m.publish_us);
        self.visible.add(now - m.match_us);
    }

    fn finish(&mut self) -> Value {
        json!({
            "invalid_times":self.invalid_times,
            "match_push":self.inner.json_and_reset(),
            "push_recv":self.network.json_and_reset(),
            "match_recv":self.match_recv.json_and_reset(),
            "recv_publish":self.processing.json_and_reset(),
            "publish_read":self.ipc.json_and_reset(),
            "match_read":self.visible.json_and_reset()
        })
    }
}

#[derive(Default)]
pub(super) struct Latency {
    feeds: [[Feed; 2]; 4],
    pub(super) read_decision: Hist,
    pub(super) match_decision: Hist,
}

impl Latency {
    pub(super) fn observe(&mut self, m: &TfMsg, now: i64) {
        if m.version != VERSION {
            return;
        }
        let v = match m.venue {
            x if x == Venue::Bitget as u8 => 0,
            x if x == Venue::Gate as u8 => 1,
            x if x == Venue::BinanceFutures as u8 => 2,
            x if x == Venue::Bybit as u8 => 3,
            _ => return,
        };
        let k = match m.kind {
            KIND_QUOTE => 0,
            KIND_TRADE => 1,
            _ => return,
        };
        self.feeds[v][k].observe(m, now);
    }

    pub(super) fn finish(mut self) -> Value {
        let mut output = json!({
            "bn_read_decision":self.read_decision.json_and_reset(),
            "bn_match_decision":self.match_decision.json_and_reset()
        });
        for (name, [quote, trade]) in super::ports::NAMES
            .into_iter()
            .chain(["bybit"])
            .zip(&mut self.feeds)
        {
            output[name] = json!({"bbo":quote.finish(),"trade":trade.finish()});
        }
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn measure_futures_by_stream_without_spot_or_unknown_venues() {
        let mut timing = Latency::default();
        let mut m = TfMsg {
            version: VERSION,
            flags: 0,
            asset: 0,
            kind: KIND_QUOTE,
            venue: Venue::BinanceFutures as u8,
            side: 0,
            factor_mask: 0,
            seq: 1,
            symbol: [0; 16],
            match_us: 1000,
            send_us: 1010,
            recv_us: 1025,
            publish_us: 1028,
            update_id: 0,
            bid: 10.,
            bid_size: 1.,
            ask: 11.,
            ask_size: 2.,
            factors: [0.; 24],
        };
        timing.observe(&m, 1030);
        for venue in [Venue::BinanceSpot as u8, Venue::Bybit as u8, 255] {
            m.venue = venue;
            timing.observe(&m, 1030);
        }
        m.venue = Venue::Gate as u8;
        m.kind = KIND_TRADE;
        timing.observe(&m, 1027);
        timing.observe(&m, 1031);
        m.venue = Venue::Bitget as u8;
        m.match_us = 1011;
        timing.observe(&m, 1033);
        let result = timing.finish();
        assert_eq!(result["bybit"]["bbo"]["match_read"]["n"], 1);
        let b = &result["binance"]["bbo"];
        for (field, us) in [
            ("match_push", 10),
            ("push_recv", 15),
            ("match_recv", 25),
            ("recv_publish", 3),
            ("publish_read", 2),
            ("match_read", 30),
        ] {
            assert_eq!(b[field]["n"], 1);
            assert_eq!(b[field]["p50"], us);
        }
        assert_eq!(result["gate"]["trade"]["invalid_times"], 1);
        assert_eq!(result["gate"]["trade"]["match_read"]["n"], 1);
        assert!(result["gate"]["bbo"]["match_read"].is_null());
        assert_eq!(result["bitget"]["trade"]["match_push"]["neg"], 1);
        assert_eq!(result["bitget"]["trade"]["match_read"]["mean"], 22.0);
    }
}

// 只读核对单独测量价格输出。只在开始时分配直方图，退出时汇总。
#[derive(Default)]
struct Trigger {
    quote: Hist,
    ready: Hist,
    end: Hist,
    end_ready: Hist,
    anchor_age: Hist,
    expired: u64,
}
#[derive(Default)]
pub(super) struct ClockAudit {
    channels: [Trigger; 5],
    same_ms: u64,
}
impl ClockAudit {
    pub(super) fn price(
        &mut self,
        r: &mkt_signal::fair_runtime::pricing::feed::Row,
        end: i64,
        ready: bool,
    ) {
        let v = match r.close {
            "binance" => 0,
            "same_ms" => {
                self.same_ms += 1;
                0
            }
            "bitget" => 1,
            "gate" => 2,
            "spot" => 3,
            "bybit" => 4,
            _ => return,
        };
        let c = &mut self.channels[v];
        c.quote.add(end - r.visible_us);
        c.end.add(end - r.trigger_source_us);
        c.anchor_age.add(r.visible_us - r.bn_visible_us);
        c.expired += u64::from(r.price.status == "expired_prediction");
        if ready {
            c.ready.add(end - r.visible_us);
            c.end_ready.add(end - r.trigger_source_us);
        }
    }
    pub(super) fn finish(self) -> Value {
        let mut out = json!({"same_ms":self.same_ms});
        for (name, mut t) in fair_cross::shared::SOURCES.into_iter().zip(self.channels) {
            out[name] = json!({"read_price":t.quote.json_and_reset(),"read_ready":t.ready.json_and_reset(),
                "source_price":t.end.json_and_reset(),"source_ready":t.end_ready.json_and_reset(),
                "anchor_age":t.anchor_age.json_and_reset(),"expired":t.expired});
        }
        out
    }
}
