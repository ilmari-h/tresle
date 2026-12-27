pub(crate) mod subscription;

use async_nats::HeaderMap;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use tresle_worker::{
    RunId, TaskId, WorkflowId,
    protocol::{self, IncomingTaskHeaders},
};

/// The first task message of a run in `TRESLE_TASKS`, without its input.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename = "run_queued")]
pub struct QueuedRun {
    /// Empty in a client of `/ws`.
    #[serde(skip)]
    pub(crate) subject: String,
    /// RFC 3339 UTC with milliseconds.
    pub timestamp: String,
    #[serde(flatten)]
    pub target: RunTarget,
}

/// What a trigger started.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged, rename_all_fields = "camelCase")]
pub enum RunTarget {
    Workflow { workflow_id: WorkflowId },
    Task { task_id: TaskId, task_version: u32 },
}

#[derive(Debug)]
pub(crate) enum QueueUpdate {
    /// A worker can have the run already. The same run can come more than once.
    Queued { run_id: RunId, run: QueuedRun },
    /// All stored messages are sent. Each later message is live.
    CaughtUp,
}

impl RunTarget {
    pub fn id(&self) -> &str {
        match self {
            Self::Workflow { workflow_id } => workflow_id.as_str(),
            Self::Task { task_id, .. } => task_id.as_str(),
        }
    }
}

impl QueuedRun {
    /// `None` for a message of a later workflow step, or for a message with bad headers.
    fn parse(subject: &str, headers: &HeaderMap, time: DateTime<Utc>) -> Option<(RunId, Self)> {
        let (_, task_id, task_version) = protocol::parse_task_subject(subject).ok()?;
        let (run_id, target) = match IncomingTaskHeaders::read(Some(headers)).ok()? {
            IncomingTaskHeaders::Standalone { run_id } => (
                run_id,
                RunTarget::Task {
                    task_id,
                    task_version,
                },
            ),
            IncomingTaskHeaders::WorkflowStart {
                run_id,
                workflow_id,
                ..
            } => (run_id, RunTarget::Workflow { workflow_id }),
            IncomingTaskHeaders::WorkflowStep { .. } => return None,
        };
        let run = Self {
            subject: subject.to_owned(),
            timestamp: time.to_rfc3339_opts(SecondsFormat::Millis, true),
            target,
        };
        Some((run_id, run))
    }
}
