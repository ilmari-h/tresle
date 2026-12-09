#[doc(hidden)]
pub mod api;
mod client;
mod config;
mod error;
mod logging;
mod model;
mod nats;
#[doc(hidden)]
pub mod protocol;
mod task;
mod worker;
mod workflow_registry;

#[cfg(feature = "napi")]
#[allow(dead_code)]
mod napi_bridge;

pub use client::{Client, TriggerResult};
pub use config::{
    AuthConfig, ConnectionConfig, ExponentialBackoff, PullBackoff, StreamMode, TlsConfig,
    WorkerConfig,
};
pub use error::WorkerError;
pub use task::Project;
#[doc(hidden)]
pub use task::{DynamicTask, Registration};
pub use tresle_results_store::{
    ExecutionId, IdError, MAX_ID_BYTES, MAX_PROJECT_ID_BYTES, NatsResultsStore, ProjectId,
    ResultKey, ResultsStore, ResultsStoreError, RunId, RunTaskNode, TaskId, TaskOutcome,
    TaskResult, WorkflowId, WorkflowVersion, checkin,
};
/// The crate that a task crate depends on. Its items are also exported at the root of this crate.
pub use tresle_tasks;
pub use tresle_tasks::{
    Composable, ErrorInfo, Idempotency, RetryPolicy, Task, TaskContext, TaskError, TaskRef,
    Triggerable, Workflow,
};
pub use worker::{RunningWorker, Worker};
