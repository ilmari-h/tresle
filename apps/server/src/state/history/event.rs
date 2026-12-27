use serde::{Deserialize, Serialize};
use tresle_worker::{RunId, RunTaskNode, WorkflowId};

/// One message of `TRESLE_HISTORY` without its payloads. `sequence` finds the full message.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HistoryEvent {
    /// The position in `TRESLE_HISTORY`. Zero in a client of `/ws`.
    #[serde(skip)]
    pub(crate) sequence: u64,
    #[serde(flatten)]
    pub kind: HistoryEventKind,
}

/// Each `timestamp` is RFC 3339 UTC with milliseconds. The messages in NATS call it `at`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum HistoryEventKind {
    WorkflowStarted {
        workflow_id: WorkflowId,
        #[serde(rename(deserialize = "at"), alias = "timestamp")]
        timestamp: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_node_id: Option<String>,
    },
    WorkflowCompleted {
        #[serde(rename(deserialize = "at"), alias = "timestamp")]
        timestamp: String,
    },
    WorkflowFailed {
        #[serde(rename(deserialize = "at"), alias = "timestamp")]
        timestamp: String,
    },
    TaskStarted {
        node: RunTaskNode,
        attempt: u32,
        #[serde(rename(deserialize = "at"), alias = "timestamp")]
        timestamp: String,
    },
    TaskRetrying {
        node: RunTaskNode,
        attempt: u32,
        #[serde(rename(deserialize = "at"), alias = "timestamp")]
        timestamp: String,
    },
    /// The terminal receipt of a task. Its message in NATS has no `type` field.
    TaskFinished(Receipt),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Receipt {
    pub status: FinishedStatus,
    #[serde(default)]
    pub attempt: u32,
    pub node: RunTaskNode,
    #[serde(rename(deserialize = "at"), alias = "timestamp")]
    pub timestamp: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum FinishedStatus {
    Completed,
    Failed,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ParseError {
    #[error("the subject is not a history subject")]
    Subject,
    #[error(transparent)]
    RunId(#[from] tresle_worker::IdError),
    #[error(transparent)]
    Payload(#[from] serde_json::Error),
}

impl HistoryEvent {
    /// Subject: `tresle.history.<project>.<run>.<execution>` for a receipt, or
    /// `tresle.history.<project>.<run>.event.<id>` for each other event.
    pub(crate) fn parse(
        subject: &str,
        sequence: u64,
        payload: &[u8],
    ) -> Result<(RunId, Self), ParseError> {
        let mut parts = subject.split('.').skip(3);
        let (Some(run_id), Some(key)) = (parts.next(), parts.next()) else {
            return Err(ParseError::Subject);
        };
        let kind = if key == "event" {
            serde_json::from_slice(payload)?
        } else {
            HistoryEventKind::TaskFinished(serde_json::from_slice(payload)?)
        };
        Ok((RunId::try_from(run_id)?, Self { sequence, kind }))
    }

    /// `None` for an event of the full run.
    pub fn node(&self) -> Option<&RunTaskNode> {
        match &self.kind {
            HistoryEventKind::TaskStarted { node, .. }
            | HistoryEventKind::TaskRetrying { node, .. }
            | HistoryEventKind::TaskFinished(Receipt { node, .. }) => Some(node),
            HistoryEventKind::WorkflowStarted { .. }
            | HistoryEventKind::WorkflowCompleted { .. }
            | HistoryEventKind::WorkflowFailed { .. } => None,
        }
    }

    /// How the run ended, if this event ends it. The receipt of a standalone task also ends its run.
    pub fn run_end(&self) -> Option<FinishedStatus> {
        match &self.kind {
            HistoryEventKind::WorkflowCompleted { .. } => Some(FinishedStatus::Completed),
            HistoryEventKind::WorkflowFailed { .. } => Some(FinishedStatus::Failed),
            HistoryEventKind::TaskFinished(receipt) if is_standalone(&receipt.node) => {
                Some(receipt.status)
            }
            _ => None,
        }
    }

    pub fn timestamp(&self) -> &str {
        match &self.kind {
            HistoryEventKind::WorkflowStarted { timestamp, .. }
            | HistoryEventKind::WorkflowCompleted { timestamp }
            | HistoryEventKind::WorkflowFailed { timestamp }
            | HistoryEventKind::TaskStarted { timestamp, .. }
            | HistoryEventKind::TaskRetrying { timestamp, .. }
            | HistoryEventKind::TaskFinished(Receipt { timestamp, .. }) => timestamp,
        }
    }
}

/// True for a task that a trigger started on its own.
pub(crate) fn is_standalone(node: &RunTaskNode) -> bool {
    node.workflow_version.is_none() && node.workflow_path.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_subject_tells_a_receipt_from_an_event() {
        let node = r#"{"nodeId":"run-1:0","step":0,"taskId":"t","taskVersion":1}"#;
        let receipt = format!(
            r#"{{"status":"failed","attempt":2,"at":"2026-01-01T00:00:00.000Z","node":{node}}}"#
        );
        let (run_id, event) =
            HistoryEvent::parse("tresle.history.billing.run-1.0", 7, receipt.as_bytes()).unwrap();
        assert_eq!((run_id.as_str(), event.sequence), ("run-1", 7));
        assert!(matches!(
            event.kind,
            HistoryEventKind::TaskFinished(Receipt {
                status: FinishedStatus::Failed,
                attempt: 2,
                ..
            })
        ));

        let started = format!(
            r#"{{"type":"task_started","attempt":1,"at":"2026-01-01T00:00:00.000Z","input":5,"node":{node}}}"#
        );
        let (_, event) = HistoryEvent::parse(
            "tresle.history.billing.run-1.event.run-1:0:1:task_started",
            8,
            started.as_bytes(),
        )
        .unwrap();
        assert!(matches!(event.kind, HistoryEventKind::TaskStarted { .. }));
    }
}
