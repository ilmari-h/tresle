//! The JSON bodies of the trigger route of the tresle server.

use crate::{TaskId, WorkflowId, WorkflowVersion};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerRequest {
    #[serde(flatten)]
    pub target: TriggerTarget,
    pub input: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency: Option<IdempotencyRequest>,
}

/// Serialized as `{ "task": { "id", "version" } }` or `{ "workflow": { "id", "version" } }`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum TriggerTarget {
    Task {
        id: TaskId,
        version: u32,
    },
    Workflow {
        id: WorkflowId,
        version: WorkflowVersion,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IdempotencyRequest {
    pub key: String,
    pub ttl_ms: u64,
}
