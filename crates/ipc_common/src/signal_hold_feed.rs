//! Transport of [`SignalHoldMsg`]. The service is shared across deployments
//! (`factor_pub/` is not namespaced), because the factor process may run under
//! another `IPC_NAMESPACE` than the traders. It keeps no history: a rule is
//! repeated every second, and replaying old ones could look like a new entry.
use crate::iceoryx_publisher::GenericPublisher;
use anyhow::{ensure, Context, Result};
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;
use signal_common::signal_hold::{SignalHoldMsg, SIGNAL_HOLD_PAYLOAD};

/// Manager strategy name of the position table that drives the feed. Unset in
/// a process means that the process does not use the feed.
pub const SIGNAL_HOLD_STRATEGY_ENV: &str = "ARB_SIGNAL_HOLD_STRATEGY";
const PREFIX: &str = "factor_pub";
const HISTORY: usize = 0;
/// Every rule is sent in one burst per second; Spread02 has 48.
const BUFFER: usize = 1024;

pub fn strategy_from_env() -> Result<Option<String>> {
    match std::env::var(SIGNAL_HOLD_STRATEGY_ENV) {
        Ok(raw) if !raw.trim().is_empty() => {
            let name = raw.trim();
            ensure!(
                name.len() <= 100
                    && name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')),
                "invalid {SIGNAL_HOLD_STRATEGY_ENV}: {name}"
            );
            Ok(Some(name.to_string()))
        }
        _ => Ok(None),
    }
}

fn channel(strategy: &str) -> String {
    format!("signal_hold_{strategy}")
}

pub struct SignalHoldPublisher(GenericPublisher<SIGNAL_HOLD_PAYLOAD>);

impl SignalHoldPublisher {
    pub fn new(strategy: &str) -> Result<Self> {
        GenericPublisher::new_with_prefix_and_queue_limits(
            PREFIX,
            &channel(strategy),
            HISTORY,
            BUFFER,
        )
        .map(Self)
    }

    pub fn publish(&self, msg: &SignalHoldMsg) -> Result<()> {
        self.0.publish_with(SIGNAL_HOLD_PAYLOAD, |out| {
            out.copy_from_slice(&msg.encode())
        })
    }
}

pub struct SignalHoldSubscriber {
    subscriber: Subscriber<ipc::Service, [u8; SIGNAL_HOLD_PAYLOAD], ()>,
    _node: Node<ipc::Service>,
}

impl SignalHoldSubscriber {
    /// `Ok(None)` when the process does not use the feed.
    pub fn from_env() -> Result<Option<Self>> {
        strategy_from_env()?
            .map(|strategy| Self::new(&strategy))
            .transpose()
    }

    pub fn new(strategy: &str) -> Result<Self> {
        let service = format!("{PREFIX}/{}", channel(strategy));
        let node = NodeBuilder::new().create::<ipc::Service>()?;
        let subscriber = node
            .service_builder(&ServiceName::new(&service)?)
            .publish_subscribe::<[u8; SIGNAL_HOLD_PAYLOAD]>()
            .max_publishers(1)
            .max_subscribers(32)
            .history_size(HISTORY)
            .subscriber_max_buffer_size(BUFFER)
            .open_or_create()
            .with_context(|| format!("open signal hold service {service}"))?
            .subscriber_builder()
            .buffer_size(BUFFER)
            .create()?;
        log::info!("signal hold feed ready: {service}");
        Ok(Self {
            subscriber,
            _node: node,
        })
    }

    /// Next message, or `None` when the queue is empty. Undecodable samples are
    /// skipped.
    pub fn next(&self) -> Option<SignalHoldMsg> {
        loop {
            match self.subscriber.receive() {
                Ok(Some(sample)) => {
                    if let Some(msg) = SignalHoldMsg::decode(sample.payload()) {
                        return Some(msg);
                    }
                    log::warn!("signal hold feed: undecodable message skipped");
                }
                Ok(None) => return None,
                Err(err) => {
                    log::warn!("signal hold feed: receive failed: {err:?}");
                    return None;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_rules_arrive_in_order_and_late_subscribers_see_no_history() {
        let name = format!("test_{}", std::process::id());
        let early = SignalHoldSubscriber::new(&name).unwrap();
        let publisher = SignalHoldPublisher::new(&name).unwrap();
        let msg = |qty| SignalHoldMsg::new("FILUSDT", "a", qty, 200, 100, 60).unwrap();
        publisher.publish(&msg(1.0)).unwrap();
        publisher.publish(&msg(2.0)).unwrap();
        assert_eq!(early.next(), Some(msg(1.0)));
        assert_eq!(early.next(), Some(msg(2.0)));
        assert_eq!(early.next(), None);

        let late = SignalHoldSubscriber::new(&name).unwrap();
        publisher.publish(&msg(3.0)).unwrap();
        assert_eq!(late.next(), Some(msg(3.0)));
        assert_eq!(late.next(), None);
    }
}
