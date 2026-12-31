//! Passes the rule positions to the hedge strategies on the strategy clock.
use super::monitor_channel::MonitorChannel;
use ipc_common::signal_hold_feed::SignalHoldSubscriber;

pub fn poll(feed: &SignalHoldSubscriber) {
    let Some(mut msg) = feed.next() else {
        return;
    };
    let strategy_mgr = MonitorChannel::instance().strategy_mgr();
    let mut strategy_mgr = strategy_mgr.borrow_mut();
    loop {
        strategy_mgr.update_signal_model(&msg);
        match feed.next() {
            Some(next) => msg = next,
            None => return,
        }
    }
}
