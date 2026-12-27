pub(crate) mod subscription;

use async_nats::HeaderMap;
use chrono::{DateTime, SecondsFormat, Utc};
use tresle_worker::{
    RunId, TaskId, WorkflowId,
    protocol::{self, IncomingTaskHeaders},
};

/// The first task message of a run in `TRESLE_TASKS`, without its input.
#[derive(Clone, Debug)]
pub(crate) struct QueuedRun {
    pub subject: String,
    /// RFC 3339 UTC with milliseconds.
    pub timestamp: String,
    pub target: RunTarget,
}

/// What a trigger started.
#[derive(Clone, Debug)]
pub(crate) enum RunTarget {
    Workflow(WorkflowId),
    Task { id: TaskId, version: u32 },
}

#[derive(Debug)]
pub(crate) enum QueueUpdate {
    /// A worker can have the run already. The same run can come more than once.
    Queued { run_id: RunId, run: QueuedRun },
    /// All stored messages are sent. Each later message is live.
    CaughtUp,
}

impl RunTarget {
    pub(crate) fn id(&self) -> &str {
        match self {
            Self::Workflow(id) => id.as_str(),
            Self::Task { id, .. } => id.as_str(),
        }
    }
}

impl QueuedRun {
    /// `None` for a message of a later workflow step, or for a message with bad headers.
    fn parse(subject: &str, headers: &HeaderMap, time: DateTime<Utc>) -> Option<(RunId, Self)> {
        let (_, id, version) = protocol::parse_task_subject(subject).ok()?;
        let (run_id, target) = match IncomingTaskHeaders::read(Some(headers)).ok()? {
            IncomingTaskHeaders::Standalone { run_id } => (run_id, RunTarget::Task { id, version }),
            IncomingTaskHeaders::WorkflowStart {
                run_id,
                workflow_id,
                ..
            } => (run_id, RunTarget::Workflow(workflow_id)),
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
