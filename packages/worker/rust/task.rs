use crate::{
    ConnectionConfig, IdError, ProjectId, ResultsStore, TaskId, WorkflowId, WorkflowVersion,
    error::TaskError,
    model::{Handler, RetryPolicy, TaskContext},
};
use serde::{Serialize, de::DeserializeOwned};
use std::{future::Future, marker::PhantomData, sync::Arc, time::Duration};

/// A trigger with the same key during `ttl` gives the run ID of the first trigger and starts no
/// new run.
pub struct Idempotency<I> {
    pub(crate) ttl: Duration,
    pub(crate) key: Arc<dyn Fn(&I) -> String + Send + Sync>,
}

impl<I> Clone for Idempotency<I> {
    fn clone(&self) -> Self {
        Self {
            ttl: self.ttl,
            key: self.key.clone(),
        }
    }
}

pub struct Task<I, O> {
    pub(crate) erased: ErasedTask,
    idempotency: Option<Idempotency<I>>,
    marker: PhantomData<fn(I) -> O>,
}

#[doc(hidden)]
#[derive(Clone)]
pub struct ErasedTask {
    pub id: TaskId,
    pub version: u32,
    pub retry: RetryPolicy,
    pub timeout_ms: Option<u64>,
    pub handler: Handler,
}

impl<I, O> Clone for Task<I, O> {
    fn clone(&self) -> Self {
        Self {
            erased: self.erased.clone(),
            idempotency: self.idempotency.clone(),
            marker: PhantomData,
        }
    }
}

impl<I, O> Task<I, O>
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize + Send + 'static,
{
    /// Creates a task definition.
    /// Allows passing in any process-local dependencies in `dependencies`.
    pub fn new<D, F, Fut>(
        id: impl AsRef<str>,
        version: u32,
        dependencies: D,
        handler: F,
    ) -> Result<Self, IdError>
    where
        D: Clone + Send + Sync + 'static,
        F: Fn(D, I, TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
    {
        let id = TaskId::try_from(id.as_ref())?;
        check_version(&id, version)?;
        let task_id = id.clone();
        let handler = Arc::new(move |input: serde_json::Value, context: TaskContext| {
            let parsed = serde_json::from_value::<I>(input).map_err(|error| {
                TaskError::named(
                    "InputValidationError",
                    format!("invalid input for \"{task_id}\": {error}"),
                    true,
                )
            });
            match parsed {
                Ok(value) => {
                    let task = handler(dependencies.clone(), value, context);
                    Box::pin(async move {
                        let output = task.await?;
                        serde_json::to_value(output).map_err(|error| {
                            TaskError::named("SerializationError", error.to_string(), false)
                        })
                    }) as crate::model::HandlerFuture
                }
                Err(error) => Box::pin(async move { Err(error) }),
            }
        });
        Ok(Self {
            erased: ErasedTask {
                id,
                version,
                retry: RetryPolicy::default(),
                timeout_ms: None,
                handler,
            },
            idempotency: None,
            marker: PhantomData,
        })
    }

    pub fn retry(mut self, retry: RetryPolicy) -> Self {
        self.erased.retry = retry;
        self
    }

    pub fn timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.erased.timeout_ms = Some(timeout_ms);
        self
    }

    /// `key` builds the idempotency key from the input. `ttl` has a resolution of one second.
    pub fn idempotency(
        mut self,
        ttl: Duration,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Self {
        self.idempotency = Some(Idempotency {
            ttl,
            key: Arc::new(key),
        });
        self
    }

    pub fn reference(&self) -> TaskRef<I, O> {
        TaskRef {
            id: self.erased.id.clone(),
            version: self.erased.version,
            marker: PhantomData,
        }
    }

    pub fn registration(self, concurrency: usize) -> Registration {
        Registration {
            item: RegistrationItem::Task {
                task: self.erased,
                concurrency,
            },
        }
    }

    pub fn id(&self) -> &TaskId {
        &self.erased.id
    }

    pub fn version(&self) -> u32 {
        self.erased.version
    }
}

fn check_version(id: &TaskId, version: u32) -> Result<(), IdError> {
    if version == 0 {
        return Err(IdError::ZeroVersion {
            task: id.to_string(),
        });
    }
    Ok(())
}

#[derive(Clone)]
pub struct TaskRef<I, O> {
    pub(crate) id: TaskId,
    pub(crate) version: u32,
    marker: PhantomData<fn(I) -> O>,
}

impl<I, O> TaskRef<I, O> {
    pub fn new(id: impl AsRef<str>, version: u32) -> Result<Self, IdError> {
        let id = TaskId::try_from(id.as_ref())?;
        check_version(&id, version)?;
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

#[doc(hidden)]
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStep {
    pub task_id: TaskId,
    pub task_version: u32,
    pub workflow_path: Vec<WorkflowId>,
}

pub struct Workflow<I, O> {
    pub(crate) id: WorkflowId,
    pub(crate) steps: Vec<WorkflowStep>,
    idempotency: Option<Idempotency<I>>,
    marker: PhantomData<fn(I) -> O>,
}

impl<I, O> Clone for Workflow<I, O> {
    fn clone(&self) -> Self {
        Self {
            id: self.id.clone(),
            steps: self.steps.clone(),
            idempotency: self.idempotency.clone(),
            marker: PhantomData,
        }
    }
}

/// A task or a workflow that a workflow can run as one of its parts.
pub trait Composable<I, O> {
    #[doc(hidden)]
    fn workflow_steps(&self) -> Vec<WorkflowStep>;
}

impl<I, O> Composable<I, O> for TaskRef<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        vec![WorkflowStep {
            task_id: self.id.clone(),
            task_version: self.version,
            workflow_path: vec![],
        }]
    }
}

impl<I, O> Composable<I, O> for &Task<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        vec![WorkflowStep {
            task_id: self.erased.id.clone(),
            task_version: self.erased.version,
            workflow_path: vec![],
        }]
    }
}

impl<I, O> Composable<I, O> for Workflow<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        self.steps.clone()
    }
}

impl<I, O> Composable<I, O> for &Workflow<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        self.steps.clone()
    }
}

impl<I, O> Workflow<I, O> {
    pub fn new(id: impl AsRef<str>, first: impl Composable<I, O>) -> Result<Self, IdError> {
        let id = WorkflowId::try_from(id.as_ref())?;
        let steps = nest(&id, first.workflow_steps());
        Ok(Self {
            id,
            steps,
            idempotency: None,
            marker: PhantomData,
        })
    }

    pub fn then<N>(mut self, next: impl Composable<O, N>) -> Workflow<I, N> {
        self.steps.extend(nest(&self.id, next.workflow_steps()));
        Workflow {
            id: self.id,
            steps: self.steps,
            idempotency: self.idempotency,
            marker: PhantomData,
        }
    }

    /// `key` builds the idempotency key from the workflow input. `ttl` has a resolution of one
    /// second.
    pub fn idempotency(
        mut self,
        ttl: Duration,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Self {
        self.idempotency = Some(Idempotency {
            ttl,
            key: Arc::new(key),
        });
        self
    }

    pub fn id(&self) -> &WorkflowId {
        &self.id
    }

    /// Changes when the order of the steps or the version of a step changes.
    pub fn version(&self) -> WorkflowVersion {
        workflow_version(&self.steps)
    }

    pub fn registration(self) -> Registration {
        Registration {
            item: RegistrationItem::Workflow {
                id: self.id,
                steps: self.steps,
            },
        }
    }
}

// The canonical form is the compact JSON of the steps. `@tresle/tasks` hashes the same bytes.
pub(crate) fn workflow_version(steps: &[WorkflowStep]) -> WorkflowVersion {
    let canonical = serde_json::to_vec(steps).expect("workflow steps serialize to JSON");
    WorkflowVersion::fingerprint(&canonical)
}

// Each `workflow_path` lists the workflows from the outermost to the innermost.
fn nest(id: &WorkflowId, steps: Vec<WorkflowStep>) -> Vec<WorkflowStep> {
    steps
        .into_iter()
        .map(|step| WorkflowStep {
            task_id: step.task_id,
            task_version: step.task_version,
            workflow_path: std::iter::once(id.clone())
                .chain(step.workflow_path)
                .collect(),
        })
        .collect()
}

/// A task or a workflow that a client can trigger.
pub trait Triggerable<I> {
    #[doc(hidden)]
    fn first_task(&self) -> Option<(&TaskId, u32)>;
    #[doc(hidden)]
    fn workflow(&self) -> Option<(&WorkflowId, WorkflowVersion)>;
    /// The TTL and the key for `input`, if this target has an idempotency setting.
    #[doc(hidden)]
    fn idempotency(&self, _input: &I) -> Option<(Duration, String)> {
        None
    }
}

impl<I, O> Triggerable<I> for Task<I, O> {
    fn first_task(&self) -> Option<(&TaskId, u32)> {
        Some((&self.erased.id, self.erased.version))
    }
    fn workflow(&self) -> Option<(&WorkflowId, WorkflowVersion)> {
        None
    }
    fn idempotency(&self, input: &I) -> Option<(Duration, String)> {
        self.idempotency
            .as_ref()
            .map(|idempotency| (idempotency.ttl, (idempotency.key)(input)))
    }
}

impl<I, O> Triggerable<I> for TaskRef<I, O> {
    fn first_task(&self) -> Option<(&TaskId, u32)> {
        Some((&self.id, self.version))
    }
    fn workflow(&self) -> Option<(&WorkflowId, WorkflowVersion)> {
        None
    }
}

impl<I, O> Triggerable<I> for Workflow<I, O> {
    fn first_task(&self) -> Option<(&TaskId, u32)> {
        self.steps
            .first()
            .map(|step| (&step.task_id, step.task_version))
    }
    fn workflow(&self) -> Option<(&WorkflowId, WorkflowVersion)> {
        Some((&self.id, self.version()))
    }
    fn idempotency(&self, input: &I) -> Option<(Duration, String)> {
        self.idempotency
            .as_ref()
            .map(|idempotency| (idempotency.ttl, (idempotency.key)(input)))
    }
}

#[doc(hidden)]
pub(crate) enum RegistrationItem {
    Task {
        task: ErasedTask,
        concurrency: usize,
    },
    Workflow {
        id: WorkflowId,
        steps: Vec<WorkflowStep>,
    },
}

pub struct Registration {
    pub(crate) item: RegistrationItem,
}

/// The tasks and workflows that a worker runs for one project.
pub struct Project {
    pub(crate) id: ProjectId,
    pub(crate) registrations: Vec<Registration>,
    pub(crate) connection: ConnectionConfig,
    pub(crate) results_store: Option<Arc<dyn ResultsStore>>,
}

impl Project {
    pub fn new(
        id: impl AsRef<str>,
        connection: ConnectionConfig,
        registrations: Vec<Registration>,
    ) -> Result<Self, IdError> {
        Ok(Self {
            id: ProjectId::try_from(id.as_ref())?,
            registrations,
            connection,
            results_store: None,
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_workflow_version_changes_with_the_order_and_the_task_versions() {
        let a = TaskRef::<i64, i64>::new("a", 1).unwrap();
        let b = TaskRef::<i64, i64>::new("b", 1).unwrap();
        let b2 = TaskRef::<i64, i64>::new("b", 2).unwrap();
        let ab = Workflow::new("wf", a.clone()).unwrap().then(b.clone());
        let same = Workflow::new("wf", a.clone()).unwrap().then(b.clone());
        let ba = Workflow::new("wf", b).unwrap().then(a.clone());
        let ab2 = Workflow::new("wf", a).unwrap().then(b2);
        assert_eq!(ab.version(), same.version());
        assert_ne!(ab.version(), ba.version());
        assert_ne!(ab.version(), ab2.version());
        assert_eq!(ab.version().as_str().len(), WorkflowVersion::LEN);
    }

    fn paths<I, O>(workflow: &Workflow<I, O>) -> Vec<(String, Vec<String>)> {
        workflow
            .steps
            .iter()
            .map(|step| {
                (
                    step.task_id.to_string(),
                    step.workflow_path.iter().map(ToString::to_string).collect(),
                )
            })
            .collect()
    }

    #[test]
    fn nested_workflows_list_paths_from_the_root() {
        let a = TaskRef::<i64, i64>::new("a", 1).unwrap();
        let b = TaskRef::<i64, i64>::new("b", 1).unwrap();
        let inner = Workflow::new("inner", a.clone()).unwrap().then(b.clone());
        let middle = Workflow::new("middle", inner).unwrap();
        let root = Workflow::new("root", a).unwrap().then(middle).then(b);
        assert_eq!(
            paths(&root),
            [
                ("a".into(), vec!["root".into()]),
                (
                    "a".into(),
                    vec!["root".into(), "middle".into(), "inner".into()]
                ),
                (
                    "b".into(),
                    vec!["root".into(), "middle".into(), "inner".into()]
                ),
                ("b".into(), vec!["root".into()]),
            ]
        );
    }
}
