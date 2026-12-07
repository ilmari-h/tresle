//! Task and workflow definitions for tresle. A crate that defines tasks depends only on this
//! crate. The worker and the client come from `tresle-worker`.

mod context;
mod error;
mod id;
mod task;
mod workflow;

pub use context::{RetryPolicy, TaskContext};
pub use error::{ErrorInfo, TaskError};
pub use id::{
    ExecutionId, IdError, MAX_ID_BYTES, MAX_PROJECT_ID_BYTES, ProjectId, RunId, TaskId, WorkflowId,
    WorkflowVersion,
};
pub use task::{Idempotency, Task, TaskRef};
#[doc(hidden)]
pub use task::{task_id, task_version};
pub use workflow::{Composable, Triggerable, Workflow};
#[doc(hidden)]
pub use workflow::{WorkflowStep, workflow_version};
