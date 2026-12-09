use crate::common::{WorkflowRegistration, World, eventually, ok};
use futures_util::TryStreamExt;
use tresle_worker::protocol::{self, WorkerPresence};

#[tokio::test]
async fn a_worker_writes_its_presence_and_deletes_it_when_it_stops() {
    let w = World::new().await;
    let task = w.task("present", ok(|v: i64| v));
    let wf = w.workflow("present-wf", &task);
    let worker = w
        .worker([wf.clone().registration(), task.clone().registration(3)])
        .await;
    let bucket = w.js.get_key_value(protocol::WORKERS_BUCKET).await.unwrap();
    let prefix = format!("{}.", w.project);
    let keys = || async {
        bucket
            .keys()
            .await
            .unwrap()
            .try_filter(|key| std::future::ready(key.starts_with(&prefix)))
            .try_collect::<Vec<String>>()
            .await
            .unwrap()
    };

    let key = eventually("a presence record", || async { keys().await.pop() }).await;
    let presence: WorkerPresence =
        serde_json::from_slice(&bucket.get(&key).await.unwrap().unwrap()).unwrap();
    assert_eq!(presence.project_id, w.project);
    assert_eq!(presence.sdk, "rust");
    assert_eq!(presence.pid, std::process::id());
    assert_eq!(presence.tasks.len(), 1);
    assert_eq!(presence.tasks[0].task_id, *task.id());
    assert_eq!(presence.tasks[0].version, 1);
    assert_eq!(presence.tasks[0].concurrency, 3);
    assert_eq!(presence.workflows.len(), 1);
    assert_eq!(presence.workflows[0].workflow_id, *wf.id());
    assert_eq!(presence.workflows[0].version, wf.version());

    worker.stop().await.unwrap();
    assert!(keys().await.is_empty(), "the worker deletes its presence");
}
