use crate::{ProjectId, RunId, TaskId, WorkflowId};
use serde::{Deserialize, Serialize};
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

impl RetryPolicy {
    pub const DEFAULT: Self = Self {
        max_attempts: default_attempts(),
        initial_delay_ms: default_initial(),
        max_delay_ms: default_max(),
        factor: default_factor(),
    };

    #[doc(hidden)]
    pub fn delay_ms(&self, attempt: u32) -> u64 {
        (self.initial_delay_ms as f64 * self.factor.powi(attempt.saturating_sub(1) as i32))
            .min(self.max_delay_ms as f64) as u64
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::DEFAULT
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
    pub project_id: ProjectId,
    pub task_id: TaskId,
    pub run_id: RunId,
    pub workflow_id: Option<WorkflowId>,
    pub step: u32,
    pub attempt: u32,
    pub cancellation: CancellationToken,
}

impl TaskContext {
    pub fn info(&self, message: impl AsRef<str>) {
        tracing::info!("{}", message.as_ref());
    }
    pub fn warn(&self, message: impl AsRef<str>) {
        tracing::warn!("{}", message.as_ref());
    }
    pub fn error(&self, message: impl AsRef<str>) {
        tracing::error!("{}", message.as_ref());
    }
}
