use crate::{ErrorInfo, ExecutionId, ProjectId, ResultsStoreError, RunId, RunTaskNode};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultKey {
    pub project_id: ProjectId,
    pub run_id: RunId,
    pub execution_id: ExecutionId,
}

impl ResultKey {
    pub fn new(project_id: ProjectId, run_id: RunId, execution_id: ExecutionId) -> Self {
        Self {
            project_id,
            run_id,
            execution_id,
        }
    }

    pub fn for_step(project_id: &ProjectId, run_id: &RunId, step: u32) -> Self {
        Self::new(
            project_id.clone(),
            run_id.clone(),
            ExecutionId::for_step(step),
        )
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TaskResult {
    #[serde(default)]
    pub input: Value,
    #[serde(flatten)]
    pub outcome: TaskOutcome,
    pub attempt: u32,
    pub at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node: Option<RunTaskNode>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase", tag = "status")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum TaskOutcome {
    Completed { output: Value },
    Failed { error: ErrorInfo },
}

#[async_trait]
pub trait ResultsStore: Send + Sync {
    async fn get(&self, key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError>;

    /// Stores the result only if the key is empty. Returns the result that owns the key.
    ///
    /// This operation must be atomic across all workers.
    ///
    /// If this method returns an error, the worker leaves the task message unacknowledged.
    /// NATS redelivers it after the acknowledgment wait.
    ///
    /// On redelivery, the worker calls [`ResultsStore::get`] before it runs the task. If the
    /// original write succeeded, `get` returns that result and the worker skips task execution.
    /// If no result exists, the task can run again before the next `put_if_absent` call.
    ///
    /// A store should resolve ambiguous writes when its backend can commit before it returns an
    /// error. Store errors consume the task delivery budget, and task side effects can occur more
    /// than one time.
    async fn put_if_absent(
        &self,
        key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError>;

    /// The worker and the tresle server use this only for their check-in probes.
    async fn delete(&self, key: &ResultKey) -> Result<(), ResultsStoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn task_result_keeps_the_existing_wire_shape_and_adds_input() {
        let result = TaskResult {
            input: json!({ "value": 3 }),
            outcome: TaskOutcome::Completed {
                output: json!({ "value": 6 }),
            },
            attempt: 2,
            at: "2026-01-01T00:00:00.000Z".into(),
            node: None,
        };

        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({
                "status": "completed",
                "input": { "value": 3 },
                "output": { "value": 6 },
                "attempt": 2,
                "at": "2026-01-01T00:00:00.000Z"
            })
        );
    }

    #[test]
    fn old_results_without_input_still_deserialize() {
        let result: TaskResult = serde_json::from_value(json!({
            "status": "failed",
            "error": { "name": "Error", "message": "failed" },
            "attempt": 1,
            "at": "2026-01-01T00:00:00.000Z"
        }))
        .unwrap();

        assert_eq!(result.input, Value::Null);
        assert!(matches!(result.outcome, TaskOutcome::Failed { .. }));
    }
}
