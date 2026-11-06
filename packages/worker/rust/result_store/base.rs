use super::ResultsStoreError;
use crate::{error::ErrorInfo, protocol::RunTaskNode};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultKey {
    pub run_id: String,
    pub execution_id: String,
}

impl ResultKey {
    pub fn new(run_id: impl Into<String>, execution_id: impl Into<String>) -> Self {
        Self {
            run_id: run_id.into(),
            execution_id: execution_id.into(),
        }
    }

    pub(crate) fn for_step(run_id: impl Into<String>, step: u32) -> Self {
        Self::new(run_id, step.to_string())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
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
pub enum TaskOutcome {
    Completed { output: Value },
    Failed { error: ErrorInfo },
}

#[async_trait]
pub trait ResultsStore: Send + Sync {
    async fn get(&self, key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError>;

    /// Stores the result only if the key is empty. Returns the result that owns the key.
    async fn put_if_absent(
        &self,
        key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError>;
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
