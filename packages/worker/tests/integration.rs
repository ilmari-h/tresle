use async_nats::{
    HeaderMap,
    jetstream::{self, message::PublishMessage},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tresle_worker::{StreamMode, Task, TaskError, Worker, WorkerConfig};

#[derive(Deserialize)]
struct AddInput {
    a: i64,
    b: i64,
}

#[derive(Serialize)]
struct AddOutput {
    value: i64,
}

#[tokio::test]
async fn a_rust_worker_executes_a_rust_task() {
    let servers = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into());
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let task_id = format!("rust-add-{suffix}");
    let run_id = format!("rust-run-{suffix}");
    let task = Task::new(
        task_id.clone(),
        (),
        |(), input: AddInput, _context| async move {
            Ok::<_, TaskError>(AddOutput {
                value: input.a + input.b,
            })
        },
    );
    let running = Worker::new(
        WorkerConfig {
            servers: vec![servers.clone()],
            stream_mode: Some(StreamMode::Create),
            ..Default::default()
        },
        vec![task.registration(10)],
    )
    .start()
    .await
    .unwrap();

    let client = async_nats::connect(servers).await.unwrap();
    let context = jetstream::new(client.clone());
    let mut headers = HeaderMap::new();
    headers.insert("Tresle-Run-Id", run_id.as_str());
    headers.insert("Tresle-Step", "0");
    let node = json!({ "nodeId": format!("{run_id}:0"), "step": 0, "taskId": task_id });
    headers.insert(
        "Tresle-Node",
        serde_json::to_string(&node).unwrap().as_str(),
    );
    let publish = PublishMessage::build()
        .headers(headers)
        .payload(Bytes::from(
            serde_json::to_vec(&json!({ "input": { "a": 2, "b": 3 } })).unwrap(),
        ))
        .message_id(format!("{run_id}:0"));
    context
        .send_publish(format!("tresle.task.{task_id}"), publish)
        .await
        .unwrap()
        .await
        .unwrap();

    let history = context.get_stream("TRESLE_HISTORY").await.unwrap();
    let history_subject = format!("tresle.history.{run_id}.0");
    let receipt: Value = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(message) = history
                .get_last_raw_message_by_subject(&history_subject)
                .await
            {
                break serde_json::from_slice(&message.payload).unwrap();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(receipt["status"], "completed");
    assert_eq!(receipt["resultKey"]["runId"], run_id);
    assert_eq!(receipt["resultKey"]["executionId"], "0");
    assert!(receipt.get("input").is_none());
    assert!(receipt.get("output").is_none());

    let results = context.get_stream("TRESLE_RESULTS").await.unwrap();
    let result_subject = format!("tresle.result.{run_id}.0");
    let message = results
        .get_last_raw_message_by_subject(&result_subject)
        .await
        .unwrap();
    let record: Value = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(record["status"], "completed");
    assert_eq!(record["input"], json!({ "a": 2, "b": 3 }));
    assert_eq!(record["output"]["value"], 5);
    running.stop().await.unwrap();
    client.drain().await.unwrap();
}
