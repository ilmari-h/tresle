use crate::{IdError, RetryPolicy, TaskContext, TaskError, TaskId, id::is_valid_id};
use serde::{Serialize, de::DeserializeOwned};
use std::{future::Future, marker::PhantomData, time::Duration};

/// A task definition. The implementing type is the handle: a worker registers it, a workflow
/// composes it, and a client triggers it.
///
/// ```
/// use tresle_tasks::{Task, TaskContext, TaskError};
///
/// pub struct Double;
///
/// impl Task for Double {
///     const ID: &'static str = "double";
///     const VERSION: u32 = 1;
///     type Input = i64;
///     type Output = i64;
///     type Deps = ();
///
///     async fn run((): (), input: i64, _: TaskContext) -> Result<i64, TaskError> {
///         Ok(input * 2)
///     }
/// }
/// ```
///
/// A task with an invalid ID does not build:
///
/// ```compile_fail,E0080
/// # use tresle_tasks::{Task, TaskContext, TaskError, Workflow};
/// struct Bad;
///
/// impl Task for Bad {
///     const ID: &'static str = "not.valid";
///     const VERSION: u32 = 1;
///     type Input = ();
///     type Output = ();
///     type Deps = ();
///
///     async fn run((): (), (): (), _: TaskContext) -> Result<(), TaskError> {
///         Ok(())
///     }
/// }
///
/// let _ = Workflow::new("wf", Bad);
/// ```
pub trait Task: Send + Sync + 'static {
    /// ASCII letters, digits, `_`, and `-`, at most 128 bytes. Checked at compile time.
    const ID: &'static str;
    /// At least 1. Checked at compile time.
    const VERSION: u32;
    const RETRY: RetryPolicy = RetryPolicy::DEFAULT;
    /// The deadline of each attempt. `global_task_timeout_ms` of the worker can set a lower one.
    const TIMEOUT_MS: Option<u64> = None;

    type Input: Serialize + DeserializeOwned + Send + 'static;
    type Output: Serialize + DeserializeOwned + Send + 'static;
    /// The process-local values that the worker gives to each run, for example a database pool.
    type Deps: Clone + Send + Sync + 'static;

    fn run(
        deps: Self::Deps,
        input: Self::Input,
        context: TaskContext,
    ) -> impl Future<Output = Result<Self::Output, TaskError>> + Send;

    /// `Some` makes a trigger with the same key during the TTL give the run ID of the first
    /// trigger and start no new run.
    fn idempotency(_input: &Self::Input) -> Option<Idempotency> {
        None
    }

    #[doc(hidden)]
    const CHECKED: () = {
        assert!(
            is_valid_id(Self::ID),
            "Task::ID can contain only ASCII letters, digits, \"_\", and \"-\", at most 128 bytes"
        );
        assert!(Self::VERSION > 0, "Task::VERSION must be at least 1");
    };
}

#[derive(Clone, Debug)]
pub struct Idempotency {
    /// Resolution of one second.
    pub ttl: Duration,
    pub key: String,
}

pub fn task_id<T: Task>() -> TaskId {
    let () = T::CHECKED;
    TaskId::try_from(T::ID).expect("Task::CHECKED validates the ID")
}

pub fn task_version<T: Task>() -> u32 {
    let () = T::CHECKED;
    T::VERSION
}

/// A task that this process cannot name as a type, for example a TypeScript task. A workflow can
/// compose it and a client can trigger it.
pub struct TaskRef<I, O> {
    id: TaskId,
    version: u32,
    marker: PhantomData<fn(I) -> O>,
}

impl<I, O> Clone for TaskRef<I, O> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            version: self.version,
            marker: PhantomData,
        }
    }
}

impl<I, O> TaskRef<I, O> {
    pub fn new(id: impl AsRef<str>, version: u32) -> Result<Self, IdError> {
        let id = TaskId::try_from(id.as_ref())?;
        if version == 0 {
            return Err(IdError::ZeroVersion {
                task: id.to_string(),
            });
        }
        Ok(Self {
            id,
            version,
            marker: PhantomData,
        })
    }

    pub fn id(&self) -> &TaskId {
        &self.id
    }

    pub fn version(&self) -> u32 {
        self.version
    }
}
