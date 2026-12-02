mod client;
mod config;
mod error;
mod id;
mod logging;
mod model;
mod nats;
#[doc(hidden)]
pub mod protocol;
mod result_store;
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
pub use error::{ErrorInfo, TaskError, WorkerError};
pub use id::{
    ExecutionId, IdError, MAX_ID_BYTES, MAX_PROJECT_ID_BYTES, ProjectId, RunId, TaskId, WorkflowId,
    WorkflowVersion,
};
pub use model::{RetryPolicy, TaskContext};
pub use protocol::RunTaskNode;
pub use result_store::{
    NatsResultsStore, ResultKey, ResultsStore, ResultsStoreError, TaskOutcome, TaskResult,
};
pub use task::{Composable, Project, Registration, Task, TaskRef, Triggerable, Workflow};
pub use worker::{RunningWorker, Worker};
