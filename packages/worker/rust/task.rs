use crate::{
    ConnectionConfig, IdError, ProjectId, ResultsStore, TaskId, WorkflowId,
    model::{Handler, HandlerFuture},
};
use serde::{Serialize, de::DeserializeOwned};
use std::{future::Future, marker::PhantomData, sync::Arc, time::Duration};
use tresle_tasks::{
    Composable, Idempotency, RetryPolicy, Task, TaskContext, TaskError, TaskRef, Triggerable,
    Workflow, WorkflowStep, WorkflowVersion, task_id, task_version,
};

#[derive(Clone)]
pub(crate) struct UntypedTask {
    pub id: TaskId,
    pub version: u32,
    pub retry: RetryPolicy,
    pub timeout_ms: Option<u64>,
    pub handler: Handler,
}

/// Parses the input, calls `run`, and serializes the output.
fn handler<I, O, F, Fut>(id: TaskId, run: F) -> Handler
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize + Send + 'static,
    F: Fn(I, TaskContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
{
    Arc::new(move |input: serde_json::Value, context: TaskContext| {
        let parsed = serde_json::from_value::<I>(input).map_err(|error| {
            TaskError::named(
                "InputValidationError",
                format!("invalid input for \"{id}\": {error}"),
                true,
            )
        });
        match parsed {
            Ok(value) => {
                let task = run(value, context);
                Box::pin(async move {
                    let output = task.await?;
                    serde_json::to_value(output).map_err(|error| {
                        TaskError::named("SerializationError", error.to_string(), false)
                    })
                }) as HandlerFuture
            }
            Err(error) => Box::pin(async move { Err(error) }),
        }
    })
}

pub(crate) enum RegistrationItem {
    Task {
        task: UntypedTask,
        concurrency: usize,
    },
    Workflow {
        id: WorkflowId,
        steps: Vec<WorkflowStep>,
    },
}

#[doc(hidden)]
pub struct Registration {
    pub(crate) item: RegistrationItem,
}

impl<I, O> From<Workflow<I, O>> for Registration {
    fn from(workflow: Workflow<I, O>) -> Self {
        Self {
            item: RegistrationItem::Workflow {
                id: workflow.id().clone(),
                steps: workflow.steps().to_vec(),
            },
        }
    }
}

/// The tasks and workflows that a worker runs for one project.
pub struct Project {
    pub(crate) id: ProjectId,
    pub(crate) registrations: Vec<Registration>,
    pub(crate) connection: ConnectionConfig,
    pub(crate) results_store: Option<Arc<dyn ResultsStore>>,
}

impl Project {
    pub fn new(id: impl AsRef<str>, connection: ConnectionConfig) -> Result<Self, IdError> {
        Ok(Self {
            id: ProjectId::try_from(id.as_ref())?,
            registrations: Vec::new(),
            connection,
            results_store: None,
        })
    }

    /// Runs `T` with up to `concurrency` runs at the same time. Each run gets a clone of `deps`.
    pub fn task<T: Task>(mut self, _task: T, deps: T::Deps, concurrency: usize) -> Self {
        let id = task_id::<T>();
        let untyped_task = UntypedTask {
            handler: handler(id.clone(), move |input, context| {
                T::run(deps.clone(), input, context)
            }),
            id,
            version: task_version::<T>(),
            retry: T::RETRY,
            timeout_ms: T::TIMEOUT_MS,
        };
        self.registrations.push(Registration {
            item: RegistrationItem::Task {
                task: untyped_task,
                concurrency,
            },
        });
        self
    }

    /// Makes the workflow known to the clients and the other workers. The worker runs only the
    /// tasks that it registers.
    pub fn workflow<I, O>(mut self, workflow: Workflow<I, O>) -> Self {
        self.registrations.push(workflow.into());
        self
    }

    #[doc(hidden)]
    pub fn register(mut self, registration: impl Into<Registration>) -> Self {
        self.registrations.push(registration.into());
        self
    }

    /// Default: `NatsResultsStore` on the connection of the project.
    pub fn with_result_store(mut self, results_store: Arc<dyn ResultsStore>) -> Self {
        self.results_store = Some(results_store);
        self
    }

    pub fn id(&self) -> &ProjectId {
        &self.id
    }
}

type IdempotencyKey<I> = Arc<dyn Fn(&I) -> String + Send + Sync>;

/// A task with a runtime ID and a closure as the handler.
#[doc(hidden)]
pub struct DynamicTask<I, O> {
    task: UntypedTask,
    idempotency: Option<(Duration, IdempotencyKey<I>)>,
    marker: PhantomData<fn(I) -> O>,
}

impl<I, O> Clone for DynamicTask<I, O> {
    fn clone(&self) -> Self {
        Self {
            task: self.task.clone(),
            idempotency: self.idempotency.clone(),
            marker: PhantomData,
        }
    }
}

impl<I, O> DynamicTask<I, O>
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize + Send + 'static,
{
    pub fn new<F, Fut>(id: impl AsRef<str>, version: u32, run: F) -> Result<Self, IdError>
    where
        F: Fn(I, TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
    {
        let reference = TaskRef::<I, O>::new(id, version)?;
        Ok(Self {
            task: UntypedTask {
                id: reference.id().clone(),
                version,
                retry: RetryPolicy::default(),
                timeout_ms: None,
                handler: handler(reference.id().clone(), run),
            },
            idempotency: None,
            marker: PhantomData,
        })
    }

    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.task.retry = retry;
        self
    }

    pub fn timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.task.timeout_ms = Some(timeout_ms);
        self
    }

    pub fn idempotency(
        mut self,
        ttl: Duration,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Self {
        self.idempotency = Some((ttl, Arc::new(key)));
        self
    }

    pub fn reference(&self) -> TaskRef<I, O> {
        TaskRef::new(self.task.id.as_str(), self.task.version).expect("the ID is valid")
    }

    pub fn registration(self, concurrency: usize) -> Registration {
        Registration {
            item: RegistrationItem::Task {
                task: self.task,
                concurrency,
            },
        }
    }

    pub fn id(&self) -> &TaskId {
        &self.task.id
    }

    pub fn version(&self) -> u32 {
        self.task.version
    }
}

impl<I, O> Composable<I, O> for DynamicTask<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        vec![WorkflowStep {
            task_id: self.task.id.clone(),
            task_version: self.task.version,
            workflow_path: vec![],
        }]
    }
}

impl<I, O> Composable<I, O> for &DynamicTask<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        (*self).workflow_steps()
    }
}

impl<I, O> Triggerable<I> for DynamicTask<I, O> {
    fn first_task(&self) -> Option<(TaskId, u32)> {
        Some((self.task.id.clone(), self.task.version))
    }
    fn workflow(&self) -> Option<(WorkflowId, WorkflowVersion)> {
        None
    }
    fn idempotency(&self, input: &I) -> Option<Idempotency> {
        self.idempotency.as_ref().map(|(ttl, key)| Idempotency {
            ttl: *ttl,
            key: key(input),
        })
    }
}
