mod connection;
mod handshake;

use crate::state::event_stitcher::RunUpdate;
use axum::{extract::Request, response::Response};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

/// The open WebSocket connections of the server.
#[derive(Clone)]
pub(crate) struct WebSockets {
    connections: TaskTracker,
    stop: CancellationToken,
}

impl WebSockets {
    /// Each connection closes when `stop` is cancelled.
    pub(crate) fn new(stop: CancellationToken) -> Self {
        Self {
            connections: TaskTracker::new(),
            stop,
        }
    }

    /// Changes the HTTP connection of `request` to a WebSocket and sends `updates` on it, for at
    /// most `lifetime`. A request that is not a WebSocket handshake gives 400.
    pub(crate) fn accept(
        &self,
        request: Request,
        updates: broadcast::Receiver<RunUpdate>,
        lifetime: Duration,
    ) -> Result<Response, Response> {
        let (response, upgrade) = handshake::accept(request)?;
        let stop = self.stop.clone();
        self.connections.spawn(async move {
            if let Some(socket) = handshake::upgrade(upgrade).await {
                connection::run(socket, updates, lifetime, stop).await;
            }
        });
        Ok(response)
    }

    /// Waits until all connections are closed. Call it after `stop` is cancelled.
    pub(crate) async fn closed(&self) {
        self.connections.close();
        self.connections.wait().await;
    }
}
