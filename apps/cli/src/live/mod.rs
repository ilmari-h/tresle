//! The live run events of the project: one WebSocket to the server, and any number of readers.

mod follow;
mod socket;
mod views;

pub use follow::{Follow, Loaded};
pub use views::{Run, Runs};

use crate::api::Api;
use anyhow::{Result, anyhow, bail};
use socket::{OpenError, Socket};
use std::{sync::Arc, time::Duration};
use tokio::sync::{broadcast, watch};
use tokio_util::task::AbortOnDropHandle;
use tresle_server::RunUpdate;

const FIRST_RETRY: Duration = Duration::from_millis(500);
const LAST_RETRY: Duration = Duration::from_secs(10);
/// The events that a slow reader can be behind before it loses the oldest one.
const EVENT_BUFFER: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Connection {
    Connecting,
    Open,
    /// The reason. The events until the next `Open` are lost.
    Lost(String),
    /// The reason. The connection does not open again.
    Refused(String),
}

/// The connection. It opens again after a loss, and closes when the last clone drops.
#[derive(Clone)]
pub struct Live {
    connection: watch::Receiver<Connection>,
    events: broadcast::Sender<RunUpdate>,
    _task: Arc<AbortOnDropHandle<()>>,
}

impl Live {
    pub fn start(api: &Api) -> Self {
        let (sender, connection) = watch::channel(Connection::Connecting);
        let events = broadcast::Sender::new(EVENT_BUFFER);
        let task = tokio::spawn(run(api.clone(), sender, events.clone()));
        Self {
            connection,
            events,
            _task: Arc::new(AbortOnDropHandle::new(task)),
        }
    }

    /// Waits for the first connection. An error if it fails.
    pub async fn opened(&self) -> Result<()> {
        let mut connection = self.connection();
        let first = connection
            .wait_for(|connection| *connection != Connection::Connecting)
            .await
            .map_err(|_| anyhow!("the event connection stopped"))?;
        if let Connection::Lost(reason) | Connection::Refused(reason) = &*first {
            bail!("{reason}");
        }
        Ok(())
    }

    pub fn connection(&self) -> watch::Receiver<Connection> {
        self.connection.clone()
    }

    /// Gets each event from now on.
    pub fn events(&self) -> broadcast::Receiver<RunUpdate> {
        self.events.subscribe()
    }
}

async fn run(
    api: Api,
    connection: watch::Sender<Connection>,
    events: broadcast::Sender<RunUpdate>,
) {
    let mut retry = FIRST_RETRY;
    loop {
        let reason = match Socket::open(&api).await {
            Ok(mut socket) => {
                retry = FIRST_RETRY;
                connection.send_replace(Connection::Open);
                loop {
                    match socket.next().await {
                        // `Err` only means that there are no readers now.
                        Ok(event) => drop(events.send(event)),
                        Err(reason) => break reason,
                    }
                }
            }
            Err(OpenError::Refused(reason)) => {
                connection.send_replace(Connection::Refused(reason));
                return;
            }
            Err(OpenError::Failed(reason)) => reason,
        };
        connection.send_replace(Connection::Lost(reason));
        tokio::time::sleep(retry).await;
        retry = (retry * 2).min(LAST_RETRY);
    }
}

#[cfg(test)]
mod tests;
