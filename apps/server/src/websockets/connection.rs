use super::handshake::Socket;
use crate::state::event_stitcher::RunUpdate;
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::{
    sync::broadcast::{self, error::RecvError},
    time::{Instant, timeout},
};
use tokio_tungstenite::tungstenite::{
    Bytes, Message,
    protocol::{CloseFrame, frame::coding::CloseCode},
};
use tokio_util::sync::CancellationToken;
use tracing::error;

/// A client that sends nothing between two pings, also no pong, is gone.
const PING_INTERVAL: Duration = Duration::from_secs(30);
const SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// The longest time that the server waits for the close frame of the client.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

/// Sends each update to the client until one side closes the connection.
pub(super) async fn run(
    mut socket: Socket,
    updates: broadcast::Receiver<RunUpdate>,
    lifetime: Duration,
    stop: CancellationToken,
) {
    let close = tokio::select! {
        _ = stop.cancelled() => Some((CloseCode::Away, "the server stops")),
        _ = tokio::time::sleep(lifetime) => Some((CloseCode::Policy, "the token expired")),
        close = forward(&mut socket, updates) => close,
    };
    if let Some((code, reason)) = close {
        let frame = CloseFrame {
            code,
            reason: reason.into(),
        };
        let _ = timeout(CLOSE_TIMEOUT, async {
            if socket.close(Some(frame)).await.is_ok() {
                while let Some(Ok(_)) = socket.next().await {}
            }
        })
        .await;
    }
}

/// The reason to close the connection. `None` if the connection is gone.
async fn forward(
    socket: &mut Socket,
    mut updates: broadcast::Receiver<RunUpdate>,
) -> Option<(CloseCode, &'static str)> {
    let mut pings = tokio::time::interval_at(Instant::now() + PING_INTERVAL, PING_INTERVAL);
    let mut answered = true;
    loop {
        let message = tokio::select! {
            update = updates.recv() => match update {
                Ok(update) => match serde_json::to_string(&update) {
                    Ok(text) => Message::text(text),
                    Err(error) => {
                        error!("cannot encode an event of run {}: {error}", update.run_id);
                        continue;
                    }
                },
                Err(RecvError::Lagged(_)) => {
                    return Some((CloseCode::Again, "the client is too slow and lost events"));
                }
                Err(RecvError::Closed) => return Some((CloseCode::Away, "the server stops")),
            },
            incoming = socket.next() => match incoming {
                // The socket answers a ping and a close frame on its own.
                Some(Ok(_)) => {
                    answered = true;
                    continue;
                }
                Some(Err(_)) | None => return None,
            },
            _ = pings.tick() => {
                if !answered {
                    return None;
                }
                answered = false;
                Message::Ping(Bytes::new())
            }
        };
        match timeout(SEND_TIMEOUT, socket.send(message)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => return None,
        }
    }
}
