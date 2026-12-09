use crate::{
    IdError, Idempotency, Task, TaskId, TaskRef, WorkflowId, WorkflowVersion,
    task::{task_id, task_version},
};
use std::{marker::PhantomData, sync::Arc, time::Duration};

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStep {
    pub task_id: TaskId,
    pub task_version: u32,
    pub workflow_path: Vec<WorkflowId>,
}

type IdempotencyKey<I> = Arc<dyn Fn(&I) -> String + Send + Sync>;

/// A chain of tasks and workflows. The output of each part is the input of the next part.
pub struct Workflow<I, O> {
    id: WorkflowId,
    steps: Vec<WorkflowStep>,
    idempotency: Option<(Duration, IdempotencyKey<I>)>,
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

impl<T: Task> Composable<T::Input, T::Output> for T {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        vec![WorkflowStep {
            task_id: task_id::<T>(),
            task_version: task_version::<T>(),
            workflow_path: vec![],
        }]
    }
}

impl<I, O> Composable<I, O> for TaskRef<I, O> {
    fn workflow_steps(&self) -> Vec<WorkflowStep> {
        vec![WorkflowStep {
            task_id: self.id().clone(),
            task_version: self.version(),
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

    /// A trigger with the same key during `ttl` gives the run ID of the first trigger and starts
    /// no new run. `key` builds the key from the workflow input. `ttl` has a resolution of one
    /// second.
    pub fn idempotency(
        mut self,
        ttl: Duration,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Self {
        self.idempotency = Some((ttl, Arc::new(key)));
        self
    }

    pub fn id(&self) -> &WorkflowId {
        &self.id
    }

    /// Changes when the order of the steps or the version of a step changes.
    pub fn version(&self) -> WorkflowVersion {
        workflow_version(&self.steps)
    }

    #[doc(hidden)]
    pub fn steps(&self) -> &[WorkflowStep] {
        &self.steps
    }
}

// The canonical form is the compact JSON of the steps. `@tresle/tasks` hashes the same bytes.
pub fn workflow_version(steps: &[WorkflowStep]) -> WorkflowVersion {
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
    fn first_task(&self) -> Option<(TaskId, u32)>;
    #[doc(hidden)]
    fn workflow(&self) -> Option<(WorkflowId, WorkflowVersion)>;
    #[doc(hidden)]
    fn idempotency(&self, input: &I) -> Option<Idempotency>;
}

impl<T: Task> Triggerable<T::Input> for T {
    fn first_task(&self) -> Option<(TaskId, u32)> {
        Some((task_id::<T>(), task_version::<T>()))
    }
    fn workflow(&self) -> Option<(WorkflowId, WorkflowVersion)> {
        None
    }
    fn idempotency(&self, input: &T::Input) -> Option<Idempotency> {
        T::idempotency(input)
    }
}

impl<I, O> Triggerable<I> for TaskRef<I, O> {
    fn first_task(&self) -> Option<(TaskId, u32)> {
        Some((self.id().clone(), self.version()))
    }
    fn workflow(&self) -> Option<(WorkflowId, WorkflowVersion)> {
        None
    }
    fn idempotency(&self, _: &I) -> Option<Idempotency> {
        None
    }
}

impl<I, O> Triggerable<I> for Workflow<I, O> {
    fn first_task(&self) -> Option<(TaskId, u32)> {
        self.steps
            .first()
            .map(|step| (step.task_id.clone(), step.task_version))
    }
    fn workflow(&self) -> Option<(WorkflowId, WorkflowVersion)> {
        Some((self.id.clone(), self.version()))
    }
    fn idempotency(&self, input: &I) -> Option<Idempotency> {
        self.idempotency.as_ref().map(|(ttl, key)| Idempotency {
            ttl: *ttl,
            key: key(input),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TaskContext, TaskError};

    macro_rules! echo_task {
        ($name:ident, $id:literal, $version:literal) => {
            struct $name;
            impl Task for $name {
                const ID: &'static str = $id;
                const VERSION: u32 = $version;
                type Input = i64;
                type Output = i64;
                type Deps = ();
                async fn run((): (), input: i64, _: TaskContext) -> Result<i64, TaskError> {
                    Ok(input)
                }
            }
        };
    }
    echo_task!(A, "a", 1);
    echo_task!(B, "b", 1);
    echo_task!(B2, "b", 2);

    #[test]
    fn the_workflow_version_changes_with_the_order_and_the_task_versions() {
        let ab = Workflow::new("wf", A).unwrap().then(B);
        let same = Workflow::new("wf", A).unwrap().then(B);
        let ba = Workflow::new("wf", B).unwrap().then(A);
        let ab2 = Workflow::new("wf", A).unwrap().then(B2);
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
        let inner = Workflow::new("inner", A).unwrap().then(B);
        let middle = Workflow::new("middle", inner).unwrap();
        let root = Workflow::new("root", A).unwrap().then(middle).then(B);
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
