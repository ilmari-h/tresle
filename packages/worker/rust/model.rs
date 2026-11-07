use crate::{RunId, TaskId, WorkflowId, error::TaskError};
use serde::{Deserialize, Serialize};
use std::{future::Future, pin::Pin, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_initial")]
    pub initial_delay_ms: u64,
    #[serde(default = "default_max")]
    pub max_delay_ms: u64,
    #[serde(default = "default_factor")]
    pub factor: f64,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_delay_ms: 1_000,
            max_delay_ms: 60_000,
            factor: 2.0,
        }
    }
}

impl RetryPolicy {
    pub(crate) fn delay_ms(&self, attempt: u32) -> u64 {
        (self.initial_delay_ms as f64 * self.factor.powi(attempt.saturating_sub(1) as i32))
            .min(self.max_delay_ms as f64) as u64
    }
}

const fn default_attempts() -> u32 {
    5
}
const fn default_initial() -> u64 {
    1_000
}
const fn default_max() -> u64 {
    60_000
}
const fn default_factor() -> f64 {
    2.0
}

#[derive(Clone)]
pub struct TaskContext {
    pub task_id: TaskId,
    pub run_id: RunId,
    pub workflow_id: Option<WorkflowId>,
    pub step: u32,
    pub attempt: u32,
    pub cancellation: CancellationToken,
}

impl TaskContext {
    pub fn info(&self, message: impl AsRef<str>) {
        tracing::info!(task_id = %self.task_id, run_id = %self.run_id, "{}", message.as_ref());
    }
    pub fn warn(&self, message: impl AsRef<str>) {
        tracing::warn!(task_id = %self.task_id, run_id = %self.run_id, "{}", message.as_ref());
    }
    pub fn error(&self, message: impl AsRef<str>) {
        tracing::error!(task_id = %self.task_id, run_id = %self.run_id, "{}", message.as_ref());
    }
}

pub(crate) type HandlerFuture =
    Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send>>;
pub(crate) type Handler =
    Arc<dyn Fn(serde_json::Value, TaskContext) -> HandlerFuture + Send + Sync>;
