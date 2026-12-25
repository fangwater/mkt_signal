//! Time from order creation, and from its arrival here, to the socket write.
use crate::trade_request::TradeRequestMsg;
use runtime_common::{exchange::Exchange, hot_core::Histogram, time_util::get_timestamp_us};
use std::cell::RefCell;

pub struct Sent {
    pub exchange: Exchange,
    /// From the creator's timestamp, microseconds.
    pub total_us: Histogram,
    /// From the IPC receive, nanoseconds.
    pub engine_ns: Histogram,
}

thread_local! {
    static SENT: RefCell<Vec<Sent>> = const { RefCell::new(Vec::new()) };
}

pub(crate) fn sent(exchange: Exchange, msg: &TradeRequestMsg) {
    let total = get_timestamp_us().saturating_sub(msg.create_time).max(0) as u64;
    let engine = msg.ipc_recv.map(|at| at.elapsed().as_nanos() as u64);
    SENT.with_borrow_mut(|all| {
        let index = all
            .iter()
            .position(|entry| entry.exchange == exchange)
            .unwrap_or_else(|| {
                all.push(Sent {
                    exchange,
                    total_us: Histogram::default(),
                    engine_ns: Histogram::default(),
                });
                all.len() - 1
            });
        if msg.create_time > 0 {
            all[index].total_us.record(total);
        }
        if let Some(engine) = engine {
            all[index].engine_ns.record(engine);
        }
    });
}

/// Everything sent from this thread since the last call.
pub fn take() -> Vec<Sent> {
    SENT.with_borrow_mut(std::mem::take)
}
