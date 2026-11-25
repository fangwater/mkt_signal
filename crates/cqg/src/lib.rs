//! Offline CQG WebAPI protocol and contract rules.

pub mod codec;
pub mod contract;
pub mod decimal;
pub mod price;
pub mod session;

// prost carries CQG's original list indentation into generated rustdoc.
#[allow(clippy::doc_lazy_continuation, clippy::doc_overindented_list_items)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/packages.rs"));

    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/webapi_descriptor.bin"));
}
