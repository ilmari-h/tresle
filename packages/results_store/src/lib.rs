pub mod checkin;
mod error;
mod nats;
mod store;

pub use error::ResultsStoreError;
pub use nats::NatsResultsStore;
pub use store::{ResultKey, ResultsStore, TaskOutcome, TaskResult};
pub use tresle_tasks::{
    ErrorInfo, ExecutionId, IdError, MAX_ID_BYTES, MAX_PROJECT_ID_BYTES, ProjectId, RunId, TaskId,
    WorkflowId, WorkflowVersion,
};

use serde::{Deserialize, Serialize};

pub const RESULTS_STREAM: &str = "TRESLE_RESULTS";

pub fn result_subject(project: &ProjectId, run_id: &RunId, execution_id: &ExecutionId) -> String {
    format!("tresle.result.{project}.{run_id}.{execution_id}")
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct RunTaskNode {
    pub node_id: String,
    pub step: u32,
    #[cfg_attr(feature = "openapi", schema(value_type = String))]
    pub task_id: TaskId,
    pub task_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>))]
    pub workflow_version: Option<WorkflowVersion>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<String>))]
    pub parent_workflow_id: Option<WorkflowId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "openapi", schema(value_type = Vec<String>))]
    pub workflow_path: Vec<WorkflowId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
}
