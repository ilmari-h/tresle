use crate::{
    IdError, TaskId, WorkflowId,
    error::TaskError,
    model::{Handler, RetryPolicy, TaskContext},
};
use serde::{Serialize, de::DeserializeOwned};
use std::{future::Future, marker::PhantomData, sync::Arc};

#[derive(Clone)]
pub struct Task<I, O> {
    pub(crate) erased: ErasedTask,
    marker: PhantomData<fn(I) -> O>,
}

#[doc(hidden)]
#[derive(Clone)]
pub struct ErasedTask {
    pub id: TaskId,
    pub retry: RetryPolicy,
    pub timeout_ms: Option<u64>,
    pub handler: Handler,
}

impl<I, O> Task<I, O>
where
    I: DeserializeOwned + Send + 'static,
    O: Serialize + Send + 'static,
{
    /// Creates a task definition.
    /// Allows passing in any process-local dependencies in `dependencies`.
    pub fn new<D, F, Fut>(id: impl AsRef<str>, dependencies: D, handler: F) -> Result<Self, IdError>
    where
        D: Clone + Send + Sync + 'static,
        F: Fn(D, I, TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
    {
        let id = TaskId::try_from(id.as_ref())?;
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
                retry: RetryPolicy::default(),
                timeout_ms: None,
                handler,
            },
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

    pub fn reference(&self) -> TaskRef<I, O> {
        TaskRef {
            id: self.erased.id.clone(),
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
}

#[derive(Clone)]
pub struct TaskRef<I, O> {
    pub(crate) id: TaskId,
    marker: PhantomData<fn(I) -> O>,
}

impl<I, O> TaskRef<I, O> {
    pub fn new(id: impl AsRef<str>) -> Result<Self, IdError> {
        Ok(Self {
            id: TaskId::try_from(id.as_ref())?,
            marker: PhantomData,
        })
    }
    pub fn id(&self) -> &TaskId {
        &self.id
    }
}

#[doc(hidden)]
#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStep {
    pub task_id: TaskId,
    pub workflow_path: Vec<WorkflowId>,
}

#[derive(Clone)]
pub struct Workflow<I, O> {
    pub(crate) id: WorkflowId,
    pub(crate) steps: Vec<WorkflowStep>,
    marker: PhantomData<fn(I) -> O>,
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
            workflow_path: vec![],
        }]
    }
}

impl<I, O> Composable<I, O> for &Task<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        vec![WorkflowStep {
            task_id: self.erased.id.clone(),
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
            marker: PhantomData,
        })
    }

    pub fn then<N>(mut self, next: impl Composable<O, N>) -> Workflow<I, N> {
        self.steps.extend(nest(&self.id, next.workflow_steps()));
        Workflow {
            id: self.id,
            steps: self.steps,
            marker: PhantomData,
        }
    }

    pub fn id(&self) -> &WorkflowId {
        &self.id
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

// Each `workflow_path` lists the workflows from the outermost to the innermost.
fn nest(id: &WorkflowId, steps: Vec<WorkflowStep>) -> Vec<WorkflowStep> {
    steps
        .into_iter()
        .map(|step| WorkflowStep {
            task_id: step.task_id,
            workflow_path: std::iter::once(id.clone())
                .chain(step.workflow_path)
                .collect(),
        })
        .collect()
}

/// A task or a workflow that a client can trigger.
pub trait Triggerable<I> {
    #[doc(hidden)]
    fn first_task(&self) -> Option<&TaskId>;
    #[doc(hidden)]
    fn workflow_id(&self) -> Option<&WorkflowId>;
}

impl<I, O> Triggerable<I> for Task<I, O> {
    fn first_task(&self) -> Option<&TaskId> {
        Some(&self.erased.id)
    }
    fn workflow_id(&self) -> Option<&WorkflowId> {
        None
    }
}

impl<I, O> Triggerable<I> for TaskRef<I, O> {
    fn first_task(&self) -> Option<&TaskId> {
        Some(&self.id)
    }
    fn workflow_id(&self) -> Option<&WorkflowId> {
        None
    }
}

impl<I, O> Triggerable<I> for Workflow<I, O> {
    fn first_task(&self) -> Option<&TaskId> {
        self.steps.first().map(|step| &step.task_id)
    }
    fn workflow_id(&self) -> Option<&WorkflowId> {
        Some(&self.id)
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

#[cfg(test)]
mod tests {
    use super::*;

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
        let a = TaskRef::<i64, i64>::new("a").unwrap();
        let b = TaskRef::<i64, i64>::new("b").unwrap();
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
