use crate::http::error;
use axum::{body::Body, extract::Request, http::StatusCode, response::Response};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        handshake::server::create_response_with_body,
        protocol::{Role, WebSocketConfig},
    },
};
use tracing::debug;

pub(super) type Socket = WebSocketStream<TokioIo<Upgraded>>;

/// In bytes. Clients send only control frames.
const MAX_INCOMING: usize = 4 * 1024;

/// The 101 response, and the connection that is ready after the client gets the response.
pub(super) fn accept(mut request: Request) -> Result<(Response, OnUpgrade), Response> {
    let response = create_response_with_body(&request, Body::empty).map_err(|failure| {
        error(
            StatusCode::BAD_REQUEST,
            &format!("invalid WebSocket handshake: {failure}"),
        )
    })?;
    Ok((response, hyper::upgrade::on(&mut request)))
}

/// `None` if the client disconnected before the end of the handshake.
pub(super) async fn upgrade(upgrade: OnUpgrade) -> Option<Socket> {
    let upgraded = upgrade
        .await
        .inspect_err(|error| debug!("WebSocket upgrade failed: {error}"))
        .ok()?;
    let config = WebSocketConfig::default()
        .read_buffer_size(MAX_INCOMING)
        .max_message_size(Some(MAX_INCOMING))
        .max_frame_size(Some(MAX_INCOMING));
    let io = TokioIo::new(upgraded);
    Some(WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await)
}
