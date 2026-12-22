//! iceoryx2 services, named like those of the crypto processes and prefixed
//! with `IPC_NAMESPACE`.

use super::msg::{REPLY_LEN, REQUEST_LEN};
use anyhow::Result;
use iceoryx2::node::Node;
use iceoryx2::port::{publisher::Publisher, subscriber::Subscriber};
use iceoryx2::prelude::*;
use iceoryx2::service::port_factory::publish_subscribe::PortFactory;

pub const ORDER_REQS: &str = "order_reqs/emt";
pub const ORDER_RESPS: &str = "order_resps/emt";
pub const QUERY_REQS: &str = "query_reqs/emt";
/// One message per row.
pub const QUERY_RESPS: &str = "query_resps/emt";
/// Orders, trades, funds and positions, also those of other clients.
pub const ACCOUNT_PUBS: &str = "account_pubs/emt_pm";

pub type Service<const N: usize> = PortFactory<ipc::Service, [u8; N], ()>;
pub type Outlet<const N: usize> = Publisher<ipc::Service, [u8; N], ()>;
pub type Inlet<const N: usize> = Subscriber<ipc::Service, [u8; N], ()>;

pub struct Services {
    node: Node<ipc::Service>,
    namespace: String,
}
impl Services {
    pub fn new(process: &str, namespace: &str) -> Result<Self> {
        anyhow::ensure!(!namespace.is_empty(), "IPC namespace required");
        Ok(Self {
            node: NodeBuilder::new()
                .name(&NodeName::new(process)?)
                .create::<ipc::Service>()?,
            namespace: namespace.into(),
        })
    }
    fn open<const N: usize>(&self, service: &str, buffer: usize) -> Result<Service<N>> {
        let name = ServiceName::new(&format!("{}/{service}", self.namespace))?;
        Ok(self
            .node
            .service_builder(&name)
            .publish_subscribe::<[u8; N]>()
            .subscriber_max_buffer_size(buffer)
            .open_or_create()?)
    }
    pub fn requests(&self, service: &str) -> Result<Service<REQUEST_LEN>> {
        self.open(service, 1_024)
    }
    pub fn replies(&self, service: &str) -> Result<Service<REPLY_LEN>> {
        self.open(service, 4_096)
    }
}
