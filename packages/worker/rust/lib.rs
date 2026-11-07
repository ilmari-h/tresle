mod client;
mod config;
mod error;
mod history;
mod id;
mod model;
#[doc(hidden)]
pub mod protocol;
mod result_store;
mod run_plan;
mod task;
mod worker;

#[cfg(feature = "napi")]
#[allow(dead_code)]
mod napi_bridge;

pub use client::{Client, TriggerResult};
pub use config::{
    AuthConfig, ExponentialBackoff, PullBackoff, StreamMode, TlsConfig, WorkerConfig,
};
pub use error::{ErrorInfo, TaskError, WorkerError};
pub use id::{ExecutionId, IdError, MAX_ID_BYTES, RunId, TaskId, WorkflowId};
pub use model::{RetryPolicy, TaskContext};
pub use protocol::RunTaskNode;
pub use result_store::{
    NatsResultsStore, ResultKey, ResultsStore, ResultsStoreError, TaskOutcome, TaskResult,
};
pub use task::{Composable, Registration, Task, TaskRef, Triggerable, Workflow};
pub use worker::{RunningWorker, Worker};
