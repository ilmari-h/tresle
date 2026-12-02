#[path = "common/mod.rs"]
mod common;

use async_trait::async_trait;
use common::{Counter, World, config, connection, counted, eventually};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;
use tresle_worker::{
    ExecutionId, Project, ProjectId, Registration, ResultKey, ResultsStore, ResultsStoreError,
    RunId, RunningWorker, TaskError, TaskOutcome, TaskResult, Worker,
};

#[derive(Default)]
struct MemoryResultsStore {
    results: Mutex<HashMap<ResultKey, TaskResult>>,
}

impl MemoryResultsStore {
    async fn wait(&self, project: &ProjectId, run_id: &RunId, step: u32) -> TaskResult {
        let key = ResultKey::new(project.clone(), run_id.clone(), ExecutionId::for_step(step));
        eventually("a result in the memory store", || async {
            self.results.lock().await.get(&key).cloned()
        })
        .await
    }
}

#[async_trait]
impl ResultsStore for MemoryResultsStore {
    async fn get(&self, key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError> {
        Ok(self.results.lock().await.get(key).cloned())
    }

    async fn put_if_absent(
        &self,
        key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError> {
        let mut results = self.results.lock().await;
        Ok(results.entry(key.clone()).or_insert(result).clone())
    }
}

async fn start(
    w: &World,
    store: Arc<MemoryResultsStore>,
    registrations: impl IntoIterator<Item = Registration>,
) -> RunningWorker {
    let project = Project::new(
        &w.project,
        connection(),
        registrations.into_iter().collect(),
    )
    .unwrap();
    Worker::new(config(), vec![project])
        .with_result_store(store)
        .start()
        .await
        .expect("start the worker")
}

#[tokio::test]
async fn a_custom_store_records_completed_and_failed_tasks() {
    let w = World::new().await;
    let store = Arc::new(MemoryResultsStore::default());
    let completed = w.task("completed", |input: Value, _| async move {
        Ok(json!({ "value": input["value"].as_i64().unwrap() * 2 }))
    });
    let failed = w.task("failed", |_: Value, _| async {
        Err::<Value, _>(TaskError::non_retryable("expected failure"))
    });
    let running = start(
        &w,
        store.clone(),
        [
            completed.clone().registration(1),
            failed.clone().registration(1),
        ],
    )
    .await;

    let completed_run = w.trigger(&completed, json!({ "value": 4 })).await;
    let failed_run = w.trigger(&failed, Value::Null).await;
    let completed_result = store.wait(&w.project, &completed_run.id, 0).await;
    let failed_result = store.wait(&w.project, &failed_run.id, 0).await;

    assert_eq!(completed_result.input, json!({ "value": 4 }));
    assert_eq!(completed_result.attempt, 1);
    assert!(matches!(
        completed_result.outcome,
        TaskOutcome::Completed { output } if output == json!({ "value": 8 })
    ));
    assert!(matches!(
        failed_result.outcome,
        TaskOutcome::Failed { error } if error.message == "expected failure"
    ));
    assert_eq!(completed_run.receipt(0).await["status"], "completed");
    assert_eq!(failed_run.receipt(0).await["status"], "failed");

    running.stop().await.unwrap();
}

#[tokio::test]
async fn a_workflow_reads_its_predecessor_from_the_custom_store() {
    let w = World::new().await;
    let store = Arc::new(MemoryResultsStore::default());
    let first = w.task("first", |input: Value, _| async move {
        Ok(json!({ "value": input["value"].as_i64().unwrap() + 1 }))
    });
    let second = w.task("second", |input: Value, _| async move {
        Ok(input["value"].as_i64().unwrap() * 3)
    });
    let workflow = w.workflow("workflow", &first).then(&second);
    let running = start(
        &w,
        store.clone(),
        [
            workflow.clone().registration(),
            first.registration(1),
            second.registration(1),
        ],
    )
    .await;

    let run = w.trigger(&workflow, json!({ "value": 2 })).await;
    let first_result = store.wait(&w.project, &run.id, 0).await;
    let second_result = store.wait(&w.project, &run.id, 1).await;

    assert!(matches!(
        first_result.outcome,
        TaskOutcome::Completed { output } if output == json!({ "value": 3 })
    ));
    assert_eq!(second_result.input, json!({ "value": 3 }));
    assert!(matches!(
        second_result.outcome,
        TaskOutcome::Completed { output } if output == json!(9)
    ));

    running.stop().await.unwrap();
}

#[tokio::test]
async fn an_existing_custom_store_result_wins_without_running_the_task() {
    let w = World::new().await;
    let store = Arc::new(MemoryResultsStore::default());
    let calls = Counter::default();
    let task = w.task("once", counted(&calls, |_: Value| "handler"));
    let run_id = RunId::try_from(w.id("existing")).unwrap();
    let key = ResultKey::new(w.project.clone(), run_id.clone(), ExecutionId::for_step(0));
    store
        .put_if_absent(
            &key,
            TaskResult {
                input: json!({ "source": "existing" }),
                outcome: TaskOutcome::Completed {
                    output: json!("winner"),
                },
                attempt: 1,
                at: "2026-01-01T00:00:00.000Z".into(),
                node: None,
            },
        )
        .await
        .unwrap();
    let (run, enqueued) = w
        .trigger_as(run_id.as_str(), &task, json!({ "source": "trigger" }))
        .await;
    assert!(enqueued);

    let running = start(&w, store, [task.clone().registration(1)]).await;
    assert_eq!(run.receipt(0).await["status"], "completed");
    w.assert_idle(task.id(), task.version()).await;
    assert_eq!(calls.get(), 0);

    running.stop().await.unwrap();
}
