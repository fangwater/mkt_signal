//! Binary WebAPI over TLS. Business state belongs to the session driver.

use crate::{
    codec::decode_server,
    proto::web_api_2::{ClientMsg, ServerMsg},
};
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use std::{fmt, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{client::IntoClientRequest, protocol::WebSocketConfig, Message},
    Connector, MaybeTlsStream, WebSocketStream,
};

pub const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_MESSAGE: usize = 8 * 1024 * 1024;
const MAX_FRAME: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub struct RestartRequired(pub &'static str);

impl fmt::Display for RestartRequired {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "restart_required: CQG {}", self.0)
    }
}

impl std::error::Error for RestartRequired {}

pub struct Transport(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Transport {
    pub async fn connect(url: &str) -> anyhow::Result<Self> {
        Self::connect_with_tls(url, None).await
    }

    pub async fn connect_with_tls(url: &str, connector: Option<Connector>) -> anyhow::Result<Self> {
        let request = url
            .into_client_request()
            .map_err(|_| anyhow::anyhow!("invalid CQG WSS URL"))?;
        anyhow::ensure!(
            request.uri().scheme_str() == Some("wss"),
            "CQG requires WSS"
        );
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE))
            .max_frame_size(Some(MAX_FRAME));
        let (socket, _) = timeout(
            CONTROL_TIMEOUT,
            connect_async_tls_with_config(request, Some(config), true, connector),
        )
        .await
        .map_err(|_| RestartRequired("WSS connect timed out"))?
        .map_err(|_| RestartRequired("WSS handshake failed"))?;
        Ok(Self(socket))
    }

    pub async fn logon(&mut self, logon: &ClientMsg) -> anyhow::Result<ServerMsg> {
        self.send(logon).await?;
        let frame = timeout(CONTROL_TIMEOUT, self.receive())
            .await
            .map_err(|_| RestartRequired("LogonResult timed out"))??;
        anyhow::ensure!(
            frame.logon_routine_server.is_none(),
            "CQG login requires additional authentication"
        );
        Ok(frame)
    }

    pub async fn send(&mut self, message: &ClientMsg) -> Result<(), RestartRequired> {
        let wire = message.encode_to_vec();
        if wire.len() > MAX_FRAME {
            return Err(RestartRequired("outbound message too large"));
        }
        timeout(CONTROL_TIMEOUT, self.0.send(Message::Binary(wire.into())))
            .await
            .map_err(|_| RestartRequired("socket write timed out"))?
            .map_err(|_| RestartRequired("socket write failed"))
    }

    pub async fn receive(&mut self) -> Result<ServerMsg, RestartRequired> {
        loop {
            match self.0.next().await {
                Some(Ok(Message::Binary(bytes))) => {
                    return decode_server(&bytes)
                        .map_err(|_| RestartRequired("invalid protobuf in reliable stream"));
                }
                Some(Ok(Message::Ping(_))) => {
                    // Tungstenite queued the corresponding control Pong.
                    timeout(CONTROL_TIMEOUT, self.0.flush())
                        .await
                        .map_err(|_| RestartRequired("control Pong timed out"))?
                        .map_err(|_| RestartRequired("control Pong failed"))?;
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | None => return Err(RestartRequired("socket closed")),
                _ => {
                    return Err(RestartRequired(
                        "unexpected websocket message or read failure",
                    ))
                }
            }
        }
    }
}
