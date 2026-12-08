use super::Project;
use crate::{
    ServerError,
    runs::{RunStatus, RunSummary},
};
use async_nats::jetstream::{message::StreamMessage, stream::RawMessageErrorKind};
use serde_json::Value;
use tresle_worker::protocol::{self, IncomingTaskHeaders, TASKS_STREAM};

/// The most task messages that one scan of `TRESLE_TASKS` reads.
const MAX_SCAN: usize = 1000;

/// A run whose first task message is in `TRESLE_TASKS` and that no worker started yet.
pub(crate) struct QueuedRun {
    pub summary: RunSummary,
    pub input: Option<Value>,
}

impl Project {
    /// The runs of the project whose first task message waits in `TRESLE_TASKS`, oldest first.
    /// Some of them can have history already: a worker holds the message, or retries it.
    pub(crate) async fn queued_runs(&self) -> Result<Vec<QueuedRun>, ServerError> {
        let mut stream = self
            .context
            .get_stream(TASKS_STREAM)
            .await
            .map_err(ServerError::nats)?;
        let mut sequence = stream
            .info()
            .await
            .map_err(ServerError::nats)?
            .state
            .first_sequence
            .max(1);
        let filter = format!("tresle.task.{}.>", self.id);
        let mut queued = Vec::new();
        for _ in 0..MAX_SCAN {
            let message = match stream
                .get_first_raw_message_by_subject(&filter, sequence)
                .await
            {
                Ok(message) => message,
                Err(error) if matches!(error.kind(), RawMessageErrorKind::NoMessageFound) => break,
                Err(error) => return Err(ServerError::nats(error)),
            };
            sequence = message.sequence + 1;
            queued.extend(queued_run(&message));
        }
        Ok(queued)
    }
}

/// `None` for a message of a later workflow step, or for a message with bad headers.
fn queued_run(message: &StreamMessage) -> Option<QueuedRun> {
    let (project_id, task_id, _) = protocol::parse_task_subject(&message.subject).ok()?;
    let (run_id, workflow_id) = match IncomingTaskHeaders::read(Some(&message.headers)).ok()? {
        IncomingTaskHeaders::Standalone { run_id } => (run_id, task_id.to_string()),
        IncomingTaskHeaders::WorkflowStart {
            run_id,
            workflow_id,
            ..
        } => (run_id, workflow_id.to_string()),
        IncomingTaskHeaders::WorkflowStep { .. } => return None,
    };
    let input = serde_json::from_slice::<Value>(&message.payload)
        .ok()
        .and_then(|mut envelope| envelope.get_mut("input").map(Value::take));
    let millis = (message.time.unix_timestamp_nanos() / 1_000_000) as i64;
    Some(QueuedRun {
        summary: RunSummary {
            project_id: project_id.to_string(),
            run_id: run_id.to_string(),
            workflow_id,
            status: RunStatus::Queued,
            started_at: rfc3339(millis),
            finished_at: None,
            completed: 0,
            failed: 0,
            total: 0,
        },
        input,
    })
}

/// The format of the `at` fields that the workers write, so that the times sort as text.
fn rfc3339(millis: i64) -> String {
    chrono::DateTime::from_timestamp_millis(millis)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_queued_time_has_the_worker_format() {
        assert_eq!(rfc3339(1_767_225_600_123), "2026-01-01T00:00:00.123Z");
    }
}
