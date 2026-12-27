//! The JSON bodies of the trigger route of the tresle server.

use crate::{TaskId, WorkflowId, WorkflowVersion};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TriggerRequest {
    #[serde(flatten)]
    pub target: TriggerTarget,
    pub input: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency: Option<IdempotencyRequest>,
}

/// The task or the workflow to run.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum TriggerTarget {
    Task {
        #[cfg_attr(feature = "openapi", schema(value_type = String))]
        id: TaskId,
        version: u32,
    },
    Workflow {
        #[cfg_attr(feature = "openapi", schema(value_type = String))]
        id: WorkflowId,
        /// The worker log shows the version of each workflow that it registers.
        #[cfg_attr(feature = "openapi", schema(value_type = String))]
        version: WorkflowVersion,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct IdempotencyRequest {
    pub key: String,
    pub ttl_ms: u64,
}
