use crate::common::{World, connection};
use serde_json::json;
use std::time::Duration;
use tresle_worker::{Project, Workflow};

/// The shape of a task crate that depends only on `tresle-tasks`.
mod tasks {
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };
    use std::time::Duration;
    use tresle_tasks::{Idempotency, RetryPolicy, Task, TaskContext, TaskError};

    pub struct Add;

    impl Task for Add {
        const ID: &'static str = "add";
        const VERSION: u32 = 1;
        type Input = (i64, i64);
        type Output = i64;
        type Deps = ();

        async fn run((): (), (a, b): (i64, i64), _: TaskContext) -> Result<i64, TaskError> {
            Ok(a + b)
        }
    }

    /// Multiplies by the factor that the worker gives as the dependency.
    pub struct Scale;

    impl Task for Scale {
        const ID: &'static str = "scale";
        const VERSION: u32 = 2;
        type Input = i64;
        type Output = i64;
        type Deps = i64;

        async fn run(factor: i64, input: i64, _: TaskContext) -> Result<i64, TaskError> {
            Ok(input * factor)
        }
    }

    /// Fails the first attempt.
    pub struct Flaky;

    impl Task for Flaky {
        const ID: &'static str = "flaky";
        const VERSION: u32 = 1;
        const RETRY: RetryPolicy = RetryPolicy {
            max_attempts: 2,
            initial_delay_ms: 10,
            max_delay_ms: 10,
            factor: 1.0,
        };
        type Input = ();
        type Output = u32;
        type Deps = ();

        async fn run((): (), (): (), context: TaskContext) -> Result<u32, TaskError> {
            match context.attempt {
                1 => Err(TaskError::retryable("first attempt")),
                attempt => Ok(attempt),
            }
        }
    }

    /// Counts its runs. One run for each order ID during a minute.
    pub struct Charge;

    impl Task for Charge {
        const ID: &'static str = "charge";
        const VERSION: u32 = 1;
        type Input = String;
        type Output = u32;
        type Deps = Arc<AtomicU32>;

        async fn run(calls: Arc<AtomicU32>, _: String, _: TaskContext) -> Result<u32, TaskError> {
            Ok(calls.fetch_add(1, Ordering::SeqCst) + 1)
        }

        fn idempotency(order: &String) -> Option<Idempotency> {
            Some(Idempotency {
                ttl: Duration::from_secs(60),
                key: order.clone(),
            })
        }
    }
}

use tasks::{Add, Charge, Flaky, Scale};

#[tokio::test]
async fn a_workflow_of_typed_tasks_gets_the_dependencies_from_the_worker() {
    let w = World::new().await;
    let workflow = Workflow::new("add-then-scale", Add).unwrap().then(Scale);
    let project = Project::new(&w.project, connection())
        .unwrap()
        .task(Add, (), 1)
        .task(Scale, 10, 1)
        .workflow(workflow.clone());
    w.worker_for(crate::common::config(), vec![project]).await;

    let run = w.trigger(&workflow, (2, 3)).await;
    assert_eq!(run.output::<i64>(0).await, 5);
    assert_eq!(run.output::<i64>(1).await, 50);
    assert_eq!(run.result(1).await["node"]["taskVersion"], 2);

    let direct = w.trigger(&Scale, 4).await;
    assert_eq!(direct.output::<i64>(0).await, 40);
}

#[tokio::test]
async fn the_retry_constant_of_a_task_sets_its_retries() {
    let w = World::new().await;
    let project = Project::new(&w.project, connection())
        .unwrap()
        .task(Flaky, (), 1);
    w.worker_for(crate::common::config(), vec![project]).await;

    let run = w.trigger(&Flaky, ()).await;
    let result = run.result(0).await;
    assert_eq!(
        (result["attempt"].clone(), result["output"].clone()),
        (json!(2), json!(2))
    );
}

#[tokio::test]
async fn the_idempotency_function_of_a_task_reads_the_input() {
    let w = World::new().await;
    let calls = std::sync::Arc::default();
    let project = Project::new(&w.project, connection()).unwrap().task(
        Charge,
        std::sync::Arc::clone(&calls),
        1,
    );
    w.worker_for(crate::common::config(), vec![project]).await;

    let (first, first_new) = w.trigger_enqueued(&Charge, "order-1".into()).await;
    let (again, again_new) = w.trigger_enqueued(&Charge, "order-1".into()).await;
    let (other, other_new) = w.trigger_enqueued(&Charge, "order-2".into()).await;

    assert_eq!((first_new, again_new, other_new), (true, false, true));
    assert_eq!(first.id, again.id);
    first.result(0).await;
    other.result(0).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
}
