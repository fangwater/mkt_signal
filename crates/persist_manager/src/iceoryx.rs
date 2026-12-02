use anyhow::{ensure, Context, Result};
use bytes::{Buf, Bytes};
use iceoryx2::port::publisher::Publisher;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use iceoryx2::service::ipc;

use crate::runtime_common::{build_service_name, SIGNAL_PAYLOAD};
use persist_common::{
    native_codec::uniform_order_ipc_tail, record_extension::RecordExtension, FillLiquidity,
    OrderQueuePositionRecord, UNIFORM_ORDER_TAIL_BINARY_LEN,
};

const NODE_PREFIX: &str = "persist_record_";

pub fn create_sized_record_publisher<const PAYLOAD: usize>(
    prefix: &str,
    channel: &str,
) -> Result<Publisher<ipc::Service, [u8; PAYLOAD], ()>> {
    let node_name = format!("persist_ack_{}", sanitize_suffix(channel));
    let service_name = build_service_name(&format!("{}/{}", prefix, channel));
    let node = NodeBuilder::new()
        .name(&NodeName::new(&node_name)?)
        .create::<ipc::Service>()
        .with_context(|| format!("failed to create iceoryx node {}", node_name))?;
    let service = node
        .service_builder(&ServiceName::new(&service_name)?)
        .publish_subscribe::<[u8; PAYLOAD]>()
        .max_publishers(1)
        .max_subscribers(32)
        .history_size(128)
        .subscriber_max_buffer_size(256)
        .open_or_create()
        .with_context(|| format!("failed to open service {}", service_name))?;
    service
        .publisher_builder()
        .create()
        .with_context(|| format!("failed to create publisher {}", service_name))
}

pub fn create_record_subscriber(
    channel: &str,
) -> Result<Subscriber<ipc::Service, [u8; SIGNAL_PAYLOAD], ()>> {
    create_record_subscriber_with_max_publishers(channel, 1)
}

pub fn create_sized_record_subscriber<const PAYLOAD: usize>(
    channel: &str,
) -> Result<Subscriber<ipc::Service, [u8; PAYLOAD], ()>> {
    create_sized_record_subscriber_with_max_publishers(channel, 1)
}

pub fn create_record_subscriber_with_max_publishers(
    channel: &str,
    max_publishers: usize,
) -> Result<Subscriber<ipc::Service, [u8; SIGNAL_PAYLOAD], ()>> {
    create_sized_record_subscriber_with_max_publishers(channel, max_publishers)
}

pub(crate) fn create_sized_record_subscriber_with_max_publishers<const PAYLOAD: usize>(
    channel: &str,
    max_publishers: usize,
) -> Result<Subscriber<ipc::Service, [u8; PAYLOAD], ()>> {
    let node_name = format!("{}{}", NODE_PREFIX, sanitize_suffix(channel));
    let service_name = build_service_name(&format!("persist_pubs/{}", channel));

    let node = NodeBuilder::new()
        .name(&NodeName::new(&node_name)?)
        .create::<ipc::Service>()
        .with_context(|| format!("failed to create iceoryx node {}", node_name))?;

    let service = node
        .service_builder(&ServiceName::new(&service_name)?)
        .publish_subscribe::<[u8; PAYLOAD]>()
        .max_publishers(max_publishers)
        .max_subscribers(32)
        .history_size(128)
        .subscriber_max_buffer_size(256)
        .open_or_create()
        .with_context(|| format!("failed to open service {}", service_name))?;

    let subscriber = service
        .subscriber_builder()
        .create()
        .with_context(|| format!("failed to create subscriber {}", service_name))?;

    Ok(subscriber)
}

pub fn trim_trade_update_payload(payload: &[u8]) -> Result<(Bytes, bool)> {
    let (used, cqg) = trade_update_used_len(payload)?;
    Ok((Bytes::copy_from_slice(&payload[..used]), cqg))
}

pub fn trim_order_update_payload(payload: &[u8]) -> Result<Bytes> {
    let used = order_update_used_len(payload)?;
    Ok(Bytes::copy_from_slice(&payload[..used]))
}

pub fn trim_order_queue_position_payload(payload: &[u8]) -> Option<Bytes> {
    let used = OrderQueuePositionRecord::encoded_len(payload)?;
    Some(Bytes::copy_from_slice(&payload[..used]))
}

pub fn trim_uniform_order_payload(payload: &[u8]) -> Result<Bytes> {
    let tail = uniform_order_ipc_tail(payload)?;
    FillLiquidity::from_u8(tail[UNIFORM_ORDER_TAIL_BINARY_LEN - 1])
        .context("invalid uniform fill role")?;
    let used = extension_used_len(payload, &tail[UNIFORM_ORDER_TAIL_BINARY_LEN..])?;
    Ok(Bytes::copy_from_slice(&payload[..used]))
}

fn trade_update_used_len(payload: &[u8]) -> Result<(usize, bool)> {
    // Receive, event and trade times, symbol, two IDs, side, price,
    // maker flag, venue, cumulative quantity, and optional status.
    let mut cursor = payload
        .get(24..)
        .context("truncated trade update timestamps")?;
    skip_string(&mut cursor)?;
    cursor = cursor
        .get(16 + 1 + 8 + 1 + 1 + 8..)
        .context("truncated trade update base")?;
    let has_status = cursor.try_get_u8()?;
    ensure!(
        has_status <= 1,
        "invalid trade update status flag {has_status}"
    );
    cursor = cursor
        .get(usize::from(has_status)..)
        .context("truncated trade update status")?;
    let (used, extension) = parse_extension_and_padding(payload, cursor)?;
    Ok((
        used,
        extension.is_some_and(|extension| extension.cqg.is_some()),
    ))
}

fn order_update_used_len(payload: &[u8]) -> Result<usize> {
    // Receive and event times, symbol, two IDs, optional client order ID,
    // side/type/TIF, three f64s, status, raw status, exec type, raw exec type, venue.
    let mut cursor = payload
        .get(16..)
        .context("truncated order update timestamps")?;
    skip_string(&mut cursor)?;
    cursor = cursor.get(16..).context("truncated order update IDs")?;
    let has_client_order_id = cursor.try_get_u8()?;
    ensure!(
        has_client_order_id <= 1,
        "invalid order update client ID flag {has_client_order_id}"
    );
    if has_client_order_id == 1 {
        skip_string(&mut cursor)?;
    }
    cursor = cursor
        .get(3 + 24 + 1..)
        .context("truncated order update base")?;
    skip_string(&mut cursor)?;
    cursor.try_get_u8()?;
    skip_string(&mut cursor)?;
    cursor.try_get_u8()?;
    extension_used_len(payload, cursor)
}

fn extension_used_len(payload: &[u8], tail: &[u8]) -> Result<usize> {
    Ok(parse_extension_and_padding(payload, tail)?.0)
}

fn parse_extension_and_padding(
    payload: &[u8],
    mut tail: &[u8],
) -> Result<(usize, Option<RecordExtension>)> {
    let extension = RecordExtension::read(&mut tail).context("invalid IPC record extension")?;
    ensure!(
        tail.iter().all(|byte| *byte == 0),
        "nonzero IPC record padding"
    );
    Ok((payload.len() - tail.len(), extension))
}

fn skip_string(cursor: &mut &[u8]) -> Result<()> {
    let len = cursor.try_get_u32_le()? as usize;
    *cursor = cursor.get(len..).context("truncated IPC record string")?;
    Ok(())
}

fn sanitize_suffix(raw: &str) -> std::borrow::Cow<'_, str> {
    if raw.chars().all(is_valid_node_char) {
        return std::borrow::Cow::Borrowed(raw);
    }
    let sanitized: String = raw
        .chars()
        .map(|c| if is_valid_node_char(c) { c } else { '_' })
        .collect();
    std::borrow::Cow::Owned(sanitized)
}

fn is_valid_node_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '-'
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use persist_common::{OrderQueuePositionAction, SIGNAL_BBO_BINARY_LEN};

    #[test]
    fn order_queue_position_trim_drops_fixed_payload_padding() {
        let record = OrderQueuePositionRecord {
            recv_ts_us: 100,
            account_id: "binance-intra-arb01".to_string(),
            venue: 2,
            action: OrderQueuePositionAction::New,
            create_tp: 90,
            update_tp: 95,
            local_tp: 99,
            client_order_id: 42,
            tlen: 3.0,
            backlen: 2.0,
            inpos: 1.0,
        };
        let expected = record.to_bytes().unwrap();
        let mut padded = vec![0u8; SIGNAL_PAYLOAD];
        padded[..expected.len()].copy_from_slice(&expected);

        let trimmed = trim_order_queue_position_payload(&padded).unwrap();
        assert_eq!(trimmed.as_ref(), expected.as_slice());
        assert_eq!(
            OrderQueuePositionRecord::from_bytes(&trimmed).unwrap(),
            record
        );
    }

    fn uniform_payload() -> Vec<u8> {
        let mut buf = BytesMut::new();
        buf.put_i64_le(1);
        buf.put_u16_le(0);
        for value in 2..=8 {
            buf.put_i64_le(value);
        }
        buf.put_u8(1);
        buf.put_u8(0);
        buf.put_u8(0);
        buf.put_f64_le(100.0);
        buf.put_f64_le(0.0);
        buf.put_f64_le(1.0);
        buf.put_f64_le(0.0);
        buf.put_u8(0);
        buf.put_u32_le(0);
        buf.put_slice(&[0; SIGNAL_BBO_BINARY_LEN]);
        buf.put_u8(FillLiquidity::Taker as u8);
        buf.to_vec()
    }

    #[test]
    fn phase_6a_uniform_trim_keeps_fixed_signal_bbo_and_drops_padding() {
        let expected = uniform_payload();
        let mut padded = expected.clone();
        padded.extend_from_slice(&[0; 32]);

        let trimmed = trim_uniform_order_payload(&padded).unwrap();
        assert_eq!(trimmed.as_ref(), expected.as_slice());
    }

    #[test]
    fn phase_6a_uniform_trim_rejects_missing_signal_bbo_bytes() {
        let mut payload = uniform_payload();
        payload.pop();
        assert!(trim_uniform_order_payload(&payload).is_err());
    }

    #[test]
    fn phase_6a_uniform_trim_rejects_invalid_fill_role() {
        let mut payload = uniform_payload();
        *payload.last_mut().unwrap() = 3;
        payload.extend_from_slice(&[0; 32]);
        assert!(trim_uniform_order_payload(&payload).is_err());
    }

    #[test]
    fn phase_6a_order_trim_preserves_extension_or_rejects_corruption() {
        let mut payload = vec![0; 16 + 4 + 16 + 1 + 3 + 24 + 1 + 4 + 1 + 4 + 1];
        let mut section = persist_common::record_extension::CqgExtension::default();
        section.exec_order_id = Some("合约\0ID".into());
        let extension = RecordExtension::with_cqg(section);
        extension.as_ref().write(&mut payload);
        let mut padded = [0; SIGNAL_PAYLOAD];
        padded[..payload.len()].copy_from_slice(&payload);
        assert_eq!(
            trim_order_update_payload(&padded).unwrap().as_ref(),
            payload
        );
        padded[payload.len() - 1] ^= 1;
        assert!(trim_order_update_payload(&padded).is_err());
    }
}
