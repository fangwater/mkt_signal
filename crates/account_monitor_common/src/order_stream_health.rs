//! 订单私有 WS 订阅状态。单独的低频 IPC，绝不按余额、委托或成交的静默时间判定掉线。
//! 每个场所一位写者，主备各占一位。只有订单订阅 ACK 后置位，连接退出立刻清位。
use anyhow::{ensure, Result};
use iceoryx2::{
    port::{publisher::Publisher, subscriber::Subscriber},
    prelude::*,
};
use runtime_common::{ipc_service_name::build_service_name, time_util::get_timestamp_us};
use std::time::Duration;

pub const HEARTBEAT: Duration = Duration::from_secs(1);
pub const MAX_AGE_US: i64 = 3_000_000;
const CAPACITY: usize = 16;
type Packet = [u8; 16];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum OrderVenue {
    Bitget = 0,
    Gate = 1,
}

impl OrderVenue {
    fn service(self) -> String {
        build_service_name(match self {
            Self::Bitget => "account_pubs/bitget_orders_health",
            Self::Gate => "account_pubs/gate_orders_health",
        })
    }
}

/// run_connection 内部持有。退出、异常或被取消时，先通知上层断线，随后才进入重连。
pub(crate) struct OrderSession {
    notify: Option<fn(bool)>,
    ready: bool,
}

impl OrderSession {
    pub(crate) fn new(notify: Option<fn(bool)>) -> Self {
        Self {
            notify,
            ready: false,
        }
    }

    pub(crate) fn subscribed(&mut self) {
        if !self.ready {
            self.ready = true;
            if let Some(f) = self.notify {
                f(true);
            }
        }
    }
}
impl Drop for OrderSession {
    fn drop(&mut self) {
        if self.ready {
            if let Some(f) = self.notify {
                f(false);
            }
        }
    }
}

#[derive(Default)]
struct State {
    observed_us: i64,
    mask: u8,
}
impl State {
    fn encode(&self, venue: OrderVenue, now_us: i64) -> Packet {
        let mut p = [0; 16];
        p[..4].copy_from_slice(b"OHS1");
        p[4] = venue as u8;
        p[5] = self.mask;
        p[8..].copy_from_slice(&now_us.to_le_bytes());
        p
    }

    fn accept(&mut self, venue: OrderVenue, packet: &Packet) -> Result<()> {
        let t = i64::from_le_bytes(packet[8..].try_into().unwrap());
        let valid = &packet[..4] == b"OHS1"
            && packet[4] == venue as u8
            && packet[5] <= 3
            && packet[6..8] == [0, 0]
            && t > 0;
        if !valid {
            self.mask = 0;
        }
        ensure!(valid, "invalid order stream health for {venue:?}");
        self.observed_us = t;
        self.mask = packet[5];
        Ok(())
    }

    fn ready(&self, now_us: i64) -> bool {
        self.mask != 0 && (0..=MAX_AGE_US).contains(&now_us.saturating_sub(self.observed_us))
    }

    fn set(&mut self, secondary: bool, ready: bool) {
        let bit = if secondary { 2 } else { 1 };
        if ready {
            self.mask |= bit;
        } else {
            self.mask &= !bit;
        }
    }
}

/// 在账户监控线程创建，只有握手、断线和秒级定时器访问，正常私报不经过这里。
pub struct OrderHealthPublisher {
    venue: OrderVenue,
    state: State,
    tx: Publisher<ipc::Service, Packet, ()>,
}

impl OrderHealthPublisher {
    pub fn new(venue: OrderVenue) -> Result<Self> {
        Self::create(venue, &venue.service())
    }

    fn create(venue: OrderVenue, name: &str) -> Result<Self> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let service = node
            .service_builder(&ServiceName::new(name)?)
            .publish_subscribe::<Packet>()
            .max_publishers(1)
            .max_subscribers(8)
            .subscriber_max_buffer_size(CAPACITY)
            .enable_safe_overflow(true)
            .history_size(0)
            .open_or_create()?;
        let tx = service.publisher_builder().create()?;
        Ok(Self {
            venue,
            tx,
            state: State::default(),
        })
    }

    pub fn set(&mut self, secondary: bool, ready: bool) {
        self.state.set(secondary, ready);
        self.heartbeat();
    }

    pub fn heartbeat(&self) {
        if let Err(error) = self
            .tx
            .send_copy(self.state.encode(self.venue, get_timestamp_us()))
        {
            log::warn!("{:?} order health IPC send failed: {error}", self.venue);
        }
    }

    pub fn disconnect(&mut self) {
        self.state.mask = 0;
        self.heartbeat();
    }
}

struct Reader {
    venue: OrderVenue,
    state: State,
    rx: Subscriber<ipc::Service, Packet, ()>,
}
impl Reader {
    fn open(venue: OrderVenue, name: &str) -> Result<Self> {
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let service = node
            .service_builder(&ServiceName::new(name)?)
            .publish_subscribe::<Packet>()
            .max_publishers(1)
            .max_subscribers(8)
            .subscriber_max_buffer_size(CAPACITY)
            .enable_safe_overflow(true)
            .history_size(0)
            .open()?;
        let rx = service
            .subscriber_builder()
            .buffer_size(CAPACITY)
            .create()?;
        Ok(Self {
            venue,
            rx,
            state: State::default(),
        })
    }

    fn drain(&mut self) -> Result<()> {
        for _ in 0..CAPACITY {
            let Some(sample) = self.rx.receive()? else {
                break;
            };
            self.state.accept(self.venue, sample.payload())?;
        }
        Ok(())
    }
}

/// 读完两条 IPC 后用同一时刻计算年龄。mask 的低两位分别为主、备订单订阅。
#[derive(Default, Debug, Clone, Copy, serde::Serialize)]
pub struct OrderStreamSample {
    pub mask: u8,
    pub observed_us: i64,
    pub age_us: i64,
    pub ready: bool,
}

impl State {
    fn sample(&self, now_us: i64) -> OrderStreamSample {
        OrderStreamSample {
            mask: self.mask,
            observed_us: self.observed_us,
            age_us: now_us.saturating_sub(self.observed_us),
            ready: self.ready(now_us),
        }
    }
}

/// 只读。顺序固定 [Bitget, Gate]。打开后必须见到新心跳，缺报、过期或时间倒流均拒绝。
pub struct OrderStreamHealth([Reader; 2]);
impl OrderStreamHealth {
    pub fn open() -> Result<Self> {
        Ok(Self([
            Reader::open(OrderVenue::Bitget, &OrderVenue::Bitget.service())?,
            Reader::open(OrderVenue::Gate, &OrderVenue::Gate.service())?,
        ]))
    }

    pub fn poll(&mut self) -> Result<[OrderStreamSample; 2]> {
        self.poll_with(get_timestamp_us)
    }

    fn poll_with(&mut self, clock: impl FnOnce() -> i64) -> Result<[OrderStreamSample; 2]> {
        // 先读再取时，避免把本次轮询期间发布的合法心跳判成未来消息。
        for reader in &mut self.0 {
            reader.drain()?;
        }
        let now_us = clock();
        Ok(self.0.each_ref().map(|r| r.state.sample(now_us)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn order_stream_session_is_bound_to_each_connection_even_on_cancellation() {
        thread_local! {static EVENTS: Cell<u32> = const { Cell::new(0) };}
        let handler: fn(bool) =
            |active| EVENTS.with(|e| e.set(e.get() * 10 + if active { 1 } else { 2 }));
        drop(OrderSession::new(Some(handler)));
        assert_eq!(EVENTS.with(Cell::get), 0);
        for _ in 0..2 {
            let mut session = OrderSession::new(Some(handler));
            session.subscribed();
            session.subscribed();
        }
        assert_eq!(EVENTS.with(Cell::get), 1212);
    }

    #[test]
    fn order_stream_heartbeats_do_not_require_private_trades() {
        let venue = OrderVenue::Gate;
        let mut state = State::default();
        let mut reader = State::default();
        let mut t = 1_780_000_000_000_000;
        for (secondary, up, mask) in [
            (true, true, 2),
            (false, true, 3),
            (true, false, 1),
            (false, false, 0),
        ] {
            state.set(secondary, up);
            for _ in 0..20 {
                let packet = state.encode(venue, t);
                reader.accept(venue, &packet).unwrap();
                assert_eq!(reader.mask, mask);
                assert!(!reader.ready(t - 1));
                assert_eq!(reader.ready(t + MAX_AGE_US), mask != 0);
                assert!(!reader.ready(t + MAX_AGE_US + 1));
                t += 1_000_000;
            }
        }
        let mut bad = state.encode(venue, t);
        assert!(reader.accept(OrderVenue::Bitget, &bad).is_err());
        bad[5] = 4;
        assert!(reader.accept(venue, &bad).is_err());
    }

    #[test]
    fn poll_samples_clock_after_receiving_both_channels_and_rejects_real_skew() {
        let id = uuid::Uuid::new_v4();
        let bitget = format!("test-{id}/bitget");
        let gate = format!("test-{id}/gate");
        let b = OrderHealthPublisher::create(OrderVenue::Bitget, &bitget).unwrap();
        let g = OrderHealthPublisher::create(OrderVenue::Gate, &gate).unwrap();
        let mut client = OrderStreamHealth([
            Reader::open(OrderVenue::Bitget, &bitget).unwrap(),
            Reader::open(OrderVenue::Gate, &gate).unwrap(),
        ]);
        let t = 1_780_000_000_000_000;
        let mut state = State::default();
        state.set(false, true);
        b.tx.send_copy(state.encode(OrderVenue::Bitget, t)).unwrap();
        g.tx.send_copy(state.encode(OrderVenue::Gate, t + 1))
            .unwrap();
        // 若在接收前取时，下面由读钟操作引起的断线事件会被本次提前取到。
        let s = client
            .poll_with(|| {
                state.set(false, false);
                g.tx.send_copy(state.encode(OrderVenue::Gate, t + 2))
                    .unwrap();
                t + 2
            })
            .unwrap();
        assert_eq!(s.map(|x| x.ready), [true, true]);
        assert_eq!(s.map(|x| x.age_us), [2, 1]);
        assert_eq!(
            client.poll_with(|| t + 2).unwrap().map(|x| x.ready),
            [true, false]
        );
        state.set(false, true);
        g.tx.send_copy(state.encode(OrderVenue::Gate, t + 4))
            .unwrap();
        let future = client.poll_with(|| t + 3).unwrap()[1];
        assert!(!future.ready);
        assert_eq!(future.age_us, -1);
    }

    #[test]
    fn order_stream_isolated_ipc_tracks_each_exchange_and_expiry() {
        let id = uuid::Uuid::new_v4();
        let bitget = format!("test-{id}/account_pubs/bitget_orders_health");
        let gate = format!("test-{id}/account_pubs/gate_orders_health");
        let mut b = OrderHealthPublisher::create(OrderVenue::Bitget, &bitget).unwrap();
        let mut g = OrderHealthPublisher::create(OrderVenue::Gate, &gate).unwrap();
        let mut client = OrderStreamHealth([
            Reader::open(OrderVenue::Bitget, &bitget).unwrap(),
            Reader::open(OrderVenue::Gate, &gate).unwrap(),
        ]);
        assert_eq!(client.poll().unwrap().map(|s| s.ready), [false, false]);
        b.set(false, true);
        g.set(true, true);
        let fresh = client.poll().unwrap();
        assert_eq!(fresh.map(|s| s.ready), [true, true]);
        assert_eq!(fresh.map(|s| s.mask), [1, 2]);
        assert!(fresh[0].observed_us + fresh[0].age_us == fresh[1].observed_us + fresh[1].age_us);
        b.set(true, true);
        b.set(false, false);
        g.disconnect();
        assert_eq!(client.poll().unwrap().map(|s| s.ready), [true, false]);
        assert_eq!(
            client
                .poll_with(|| get_timestamp_us() + MAX_AGE_US + 1)
                .unwrap()
                .map(|s| s.ready),
            [false, false]
        );
    }
}
