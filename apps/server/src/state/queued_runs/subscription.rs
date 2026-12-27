use super::{QueueUpdate, QueuedRun};
use crate::{ServerError, state::Project};
use async_nats::{HeaderMap, jetstream::stream::RawMessageErrorKind};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use std::{
    sync::atomic::Ordering,
    time::{Duration, SystemTime},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use tresle_worker::protocol::TASKS_STREAM;

const RETRY: Duration = Duration::from_secs(1);
/// The time between two looks at the local connection counter. This sends nothing to NATS.
const RECONNECT_CHECK: Duration = Duration::from_secs(1);

/// Sends the queued runs of the project: first the stored ones, then each new one. Starts again
/// after an error or a reconnect, until `stop` is cancelled.
pub(crate) async fn run(
    project: &Project,
    updates: mpsc::Sender<QueueUpdate>,
    stop: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = stop.cancelled() => return,
            result = follow(project, &updates) => {
                if let Err(error) = result {
                    warn!(
                        "queue subscription of project \"{}\" failed, it starts again: {error}",
                        project.id
                    );
                    tokio::select! {
                        _ = stop.cancelled() => return,
                        _ = tokio::time::sleep(RETRY) => {}
                    }
                }
            }
        }
    }
}

/// `TRESLE_TASKS` is a work queue, so only the workers can have consumers on it. A core NATS
/// subscription gets a copy of each new message.
///
/// Returns `Ok` after a reconnect, because the subscription lost the messages before it.
async fn follow(project: &Project, updates: &mpsc::Sender<QueueUpdate>) -> Result<(), ServerError> {
    let connects = connects(project);
    let filter = format!("tresle.task.{}.>", project.id);
    let mut messages = project
        .client
        .subscribe(filter.clone())
        .await
        .map_err(ServerError::nats)?;
    send_stored(project, &filter, updates).await?;
    send(updates, QueueUpdate::CaughtUp).await?;

    let mut reconnect_check = tokio::time::interval(RECONNECT_CHECK);
    loop {
        tokio::select! {
            message = messages.next() => {
                let message = message
                    .ok_or_else(|| ServerError::Nats("the queue subscription ended".into()))?;
                if let Some(headers) = &message.headers {
                    send_queued(updates, &message.subject, headers, SystemTime::now().into()).await?;
                }
            }
            _ = reconnect_check.tick() => {
                if self::connects(project) != connects {
                    return Ok(());
                }
            }
        }
    }
}

async fn send_stored(
    project: &Project,
    filter: &str,
    updates: &mpsc::Sender<QueueUpdate>,
) -> Result<(), ServerError> {
    let stream = project
        .context
        .get_stream(TASKS_STREAM)
        .await
        .map_err(ServerError::nats)?;
    let mut sequence = 1;
    loop {
        let message = match stream
            .get_first_raw_message_by_subject(filter, sequence)
            .await
        {
            Ok(message) => message,
            Err(error) if matches!(error.kind(), RawMessageErrorKind::NoMessageFound) => {
                return Ok(());
            }
            Err(error) => return Err(ServerError::nats(error)),
        };
        let stored_at = DateTime::from_timestamp_nanos(message.time.unix_timestamp_nanos() as i64);
        send_queued(updates, &message.subject, &message.headers, stored_at).await?;
        sequence = message.sequence + 1;
    }
}

async fn send_queued(
    updates: &mpsc::Sender<QueueUpdate>,
    subject: &str,
    headers: &HeaderMap,
    time: DateTime<Utc>,
) -> Result<(), ServerError> {
    match QueuedRun::parse(subject, headers, time) {
        Some((run_id, run)) => send(updates, QueueUpdate::Queued { run_id, run }).await,
        None => Ok(()),
    }
}

async fn send(updates: &mpsc::Sender<QueueUpdate>, update: QueueUpdate) -> Result<(), ServerError> {
    updates.send(update).await.map_err(ServerError::nats)
}

/// How many times the client connected to NATS.
fn connects(project: &Project) -> u64 {
    project.client.statistics().connects.load(Ordering::Relaxed)
}
