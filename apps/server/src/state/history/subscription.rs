use super::{HistoryEvent, HistoryUpdate};
use crate::{ServerError, state::ProjectConnection};
use async_nats::jetstream::{
    consumer::{DeliverPolicy, pull::OrderedConfig},
    stream,
};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use tresle_worker::protocol::HISTORY_STREAM;

const RETRY: Duration = Duration::from_secs(1);
/// The time between two removals of expired events.
const EXPIRY_CHECK: Duration = Duration::from_secs(60);

/// The position of the subscription in `TRESLE_HISTORY`.
#[derive(Default)]
struct Position {
    /// The creation time of the stream, in Unix nanoseconds.
    stream_created: Option<i128>,
    last_sequence: u64,
}

/// Sends the history of the project: first the stored events, then each new one. Subscribes again
/// after an error, until `stop` is cancelled.
pub(crate) async fn run(
    project: &ProjectConnection,
    updates: mpsc::Sender<HistoryUpdate>,
    stop: CancellationToken,
) {
    let mut position = Position::default();
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            result = follow(project, &updates, &mut position) => {
                if let Err(error) = result {
                    warn!(
                        "history subscription of project \"{}\" failed, it starts again: {error}",
                        project.id
                    );
                }
            }
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(RETRY) => {}
        }
    }
}

/// Returns `Ok` when a new stream replaces the stream.
async fn follow(
    project: &ProjectConnection,
    updates: &mpsc::Sender<HistoryUpdate>,
    position: &mut Position,
) -> Result<(), ServerError> {
    let mut stream = project
        .context
        .get_stream(HISTORY_STREAM)
        .await
        .map_err(ServerError::nats)?;
    let created = created(stream.cached_info());
    if position.stream_created != Some(created) {
        send(updates, HistoryUpdate::Reset).await?;
        *position = Position {
            stream_created: Some(created),
            last_sequence: 0,
        };
    }

    let consumer = stream
        .create_consumer(OrderedConfig {
            filter_subject: format!("tresle.history.{}.>", project.id),
            deliver_policy: DeliverPolicy::ByStartSequence {
                start_sequence: position.last_sequence + 1,
            },
            ..Default::default()
        })
        .await
        .map_err(ServerError::nats)?;
    let mut caught_up = consumer.cached_info().num_pending == 0;
    if caught_up {
        send(updates, HistoryUpdate::CaughtUp).await?;
    }
    let mut messages = consumer.messages().await.map_err(ServerError::nats)?;
    let mut expiry = tokio::time::interval(EXPIRY_CHECK);

    loop {
        tokio::select! {
            _ = expiry.tick() => {
                let info = stream.info().await.map_err(ServerError::nats)?;
                if self::created(info) != created {
                    return Ok(());
                }
                let first_sequence = info.state.first_sequence;
                send(updates, HistoryUpdate::Expired { first_sequence }).await?;
            }
            message = messages.next() => {
                let message = message
                    .ok_or_else(|| ServerError::Nats("the history consumer ended".into()))?
                    .map_err(ServerError::nats)?;
                let info = message.info().map_err(ServerError::nats)?;
                // An ordered consumer that recovers before its first message starts at sequence 1.
                if info.stream_sequence > position.last_sequence {
                    position.last_sequence = info.stream_sequence;
                    match HistoryEvent::parse(&message.subject, info.stream_sequence, &message.payload) {
                        Ok((run_id, event)) => {
                            send(updates, HistoryUpdate::Event { run_id, event: Box::new(event) }).await?;
                        }
                        Err(error) => warn!("invalid history message {}: {error}", message.subject),
                    }
                }
                if !caught_up && info.pending == 0 {
                    caught_up = true;
                    send(updates, HistoryUpdate::CaughtUp).await?;
                }
            }
        }
    }
}

async fn send(
    updates: &mpsc::Sender<HistoryUpdate>,
    update: HistoryUpdate,
) -> Result<(), ServerError> {
    updates.send(update).await.map_err(ServerError::nats)
}

fn created(info: &stream::Info) -> i128 {
    info.created.unix_timestamp_nanos()
}
