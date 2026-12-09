use crate::common::{Counter, World, counted};
use serde_json::{Value, json};
use std::time::Duration;

#[tokio::test]
async fn the_key_function_reads_the_input() {
    let w = World::new().await;
    let calls = Counter::default();
    let task = w
        .task(
            "by-order",
            counted(&calls, |input: Value| input["order"].clone()),
        )
        .idempotency(Duration::from_secs(60), |input: &Value| {
            input["order"].as_str().unwrap_or_default().to_owned()
        });
    w.worker([task.clone().registration(1)]).await;

    let (first, first_new) = w
        .trigger_enqueued(&task, json!({ "order": "a", "try": 1 }))
        .await;
    let (again, again_new) = w
        .trigger_enqueued(&task, json!({ "order": "a", "try": 2 }))
        .await;
    let (other, other_new) = w.trigger_enqueued(&task, json!({ "order": "b" })).await;

    assert_eq!((first_new, again_new, other_new), (true, false, true));
    assert_eq!(first.id, again.id);
    assert_ne!(first.id, other.id);
    assert_eq!(first.output::<String>(0).await, "a");
    assert_eq!(other.output::<String>(0).await, "b");
    w.assert_idle(task.id(), task.version()).await;
    assert_eq!(calls.get(), 2);
}

#[tokio::test]
async fn the_same_key_starts_a_new_run_after_the_ttl() {
    let w = World::new().await;
    let calls = Counter::default();
    let task = w
        .task("short-ttl", counted(&calls, |_: Value| ()))
        .idempotency(Duration::from_secs(1), |_| "same".into());
    w.worker([task.clone().registration(1)]).await;

    let (first, _) = w.trigger_enqueued(&task, Value::Null).await;
    first.result(0).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let (second, second_new) = w.trigger_enqueued(&task, Value::Null).await;

    assert!(
        second_new,
        "the key expired, so the trigger starts a new run"
    );
    assert_ne!(first.id, second.id);
    second.result(0).await;
    assert_eq!(calls.get(), 2);
}
