use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tresle_worker::{
    Client, ConnectionConfig, ExecutionId, Project, ProjectId, ResultKey, ResultsStore,
    ResultsStoreError, RunId, StreamMode, Task, TaskError, TaskOutcome, TaskResult, Worker,
    WorkerConfig,
};

#[derive(Default)]
struct MemoryResultsStore {
    results: Mutex<HashMap<ResultKey, TaskResult>>,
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

#[derive(Clone, Deserialize, Serialize)]
struct DoubleInput {
    value: i64,
}

#[derive(Clone, Serialize)]
struct DoubleOutput {
    value: i64,
}

async fn double(
    (): (),
    input: DoubleInput,
    _: tresle_worker::TaskContext,
) -> Result<DoubleOutput, TaskError> {
    Ok(DoubleOutput {
        value: input.value * 2,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let connection = ConnectionConfig {
        servers: vec![std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into())],
        stream_mode: Some(StreamMode::Create),
        ..Default::default()
    };
    let task = Task::new("rust-custom-result-store", 1, (), double)?;
    let store = Arc::new(MemoryResultsStore::default());
    let project = ProjectId::try_from("examples")?;
    let running = Worker::new(
        WorkerConfig::default(),
        vec![Project::new(
            &project,
            connection.clone(),
            vec![task.clone().registration(1)],
        )?],
    )
    .with_result_store(store.clone())
    .start()
    .await?;
    let client = Client::connect(project.clone(), connection).await?;
    let trigger = client.trigger(&task, DoubleInput { value: 21 }).await?;
    let key = ResultKey::new(
        project,
        RunId::try_from(trigger.run_id.as_str())?,
        ExecutionId::for_step(0),
    );
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(result) = store.get(&key).await? {
                return Ok::<_, ResultsStoreError>(result);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;

    if let TaskOutcome::Completed { output } = result.outcome {
        println!("{}", output["value"]);
    }

    client.close().await?;
    running.stop().await?;
    Ok(())
}
