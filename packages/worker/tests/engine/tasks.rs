use crate::common::{Counter, World, counted, eventually};
use async_nats::HeaderMap;
use serde_json::{Value, json};
use std::time::Duration;
use tresle_worker::{RetryPolicy, TaskContext, TaskError, protocol};

fn retry(max_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        max_attempts,
        initial_delay_ms: 50,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_retryable_error_is_retried_and_the_run_completes_one_time() {
    let w = World::new().await;
    let calls = Counter::default();
    let flaky = w
        .task("flaky", {
            let calls = calls.clone();
            move |_: Value, _| {
                let call = calls.hit();
                async move {
                    match call {
                        1 | 2 => Err(TaskError::retryable("boom")),
                        _ => Ok("ok"),
                    }
                }
            }
        })
        .retry(retry(5));
    w.worker([flaky.clone().registration(1)]).await;

    let run = w.trigger(&flaky, Value::Null).await;

    assert_eq!(run.output::<String>(0).await, "ok");
    assert_eq!(run.result(0).await["attempt"], 3);
    assert_eq!(calls.get(), 3);
}

#[tokio::test]
async fn a_non_retryable_error_fails_the_task_at_once_and_removes_the_message() {
    let w = World::new().await;
    let calls = Counter::default();
    let bad = w.task("bad", {
        let calls = calls.clone();
        move |_: Value, _| {
            calls.hit();
            async { Err::<Value, _>(TaskError::non_retryable("nope")) }
        }
    });
    w.worker([bad.clone().registration(1)]).await;

    let run = w.trigger(&bad, Value::Null).await;

    assert_eq!(
        run.error(0).await,
        json!({ "name": "NonRetryableError", "message": "nope" })
    );
    assert_eq!(run.result(0).await["attempt"], 1);
    w.assert_idle(bad.id(), bad.version()).await;
    assert_eq!(calls.get(), 1);
}

#[tokio::test]
async fn the_last_attempt_records_the_failure() {
    let w = World::new().await;
    let always = w
        .task("always", |_: Value, _| async {
            Err::<Value, _>(TaskError::retryable("still broken"))
        })
        .retry(retry(2));
    w.worker([always.clone().registration(1)]).await;

    let run = w.trigger(&always, Value::Null).await;

    assert_eq!(run.error(0).await["message"], "still broken");
    assert_eq!(run.result(0).await["attempt"], 2);
}

#[tokio::test]
async fn a_trigger_with_the_same_idempotency_key_runs_the_task_one_time() {
    let w = World::new().await;
    let calls = Counter::default();
    let once = w
        .task("once", counted(&calls, |_: Value| ()))
        .idempotency(Duration::from_secs(60), |_| "once".into());

    let (first_run, first) = w.trigger_enqueued(&once, Value::Null).await;
    let (run, second) = w.trigger_enqueued(&once, Value::Null).await;
    assert_eq!((first, second), (true, false));
    assert_eq!(first_run.id, run.id);

    w.worker([once.clone().registration(1)]).await;
    run.result(0).await;
    w.assert_idle(once.id(), once.version()).await;
    assert_eq!(calls.get(), 1);
}

#[tokio::test]
async fn a_timeout_cancels_the_context_and_fails_the_attempt() {
    let w = World::new().await;
    let cancelled = Counter::default();
    let slow = w
        .task("slow", {
            let cancelled = cancelled.clone();
            move |_: Value, context: TaskContext| {
                let cancelled = cancelled.clone();
                // The worker drops this future on timeout, so the check runs in its own task.
                tokio::spawn(async move {
                    context.cancellation.cancelled().await;
                    cancelled.hit();
                });
                std::future::pending::<Result<(), TaskError>>()
            }
        })
        .timeout_ms(200)
        .retry(retry(1));
    w.worker([slow.clone().registration(1)]).await;

    let run = w.trigger(&slow, Value::Null).await;

    assert_eq!(run.error(0).await["name"], "TimeoutError");
    eventually("the cancelled context", || async {
        (cancelled.get() == 1).then_some(())
    })
    .await;
}

#[tokio::test]
async fn the_global_timeout_limits_tasks_with_no_timeout_or_a_longer_one() {
    let w = World::new().await;
    let pending = |_: Value, _: TaskContext| std::future::pending::<Result<(), TaskError>>();
    let unset = w.task("unset", pending).retry(retry(1));
    let longer = w
        .task("longer", pending)
        .timeout_ms(600_000)
        .retry(retry(1));
    w.worker_with(
        |config| config.global_task_timeout_ms = 200,
        [
            unset.clone().registration(1),
            longer.clone().registration(1),
        ],
    )
    .await;

    for task in [&unset, &longer] {
        let run = w.trigger(task, Value::Null).await;
        assert_eq!(run.error(0).await["name"], "TimeoutError");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_heartbeat_keeps_a_short_lease_alive_during_blocking_work() {
    let w = World::new().await;
    let calls = Counter::default();
    let blocking = w
        .task(
            "blocking",
            counted(&calls, |_: Value| {
                std::thread::sleep(Duration::from_millis(2500));
            }),
        )
        .timeout_ms(5000);
    w.worker_with(
        |config| config.ack_wait_ms = 900,
        [blocking.clone().registration(1)],
    )
    .await;

    let run = w.trigger(&blocking, Value::Null).await;

    assert_eq!(run.result(0).await["attempt"], 1);
    assert_eq!(calls.get(), 1);
}

#[tokio::test]
async fn the_worker_ignores_forged_step_and_node_headers() {
    let w = World::new().await;
    let add = w.task("add", |input: Value, _| async move {
        Ok(json!({ "value": input["a"].as_i64().unwrap() + input["b"].as_i64().unwrap() }))
    });
    w.worker([add.clone().registration(1)]).await;

    let run = w.run(&w.id("run"));
    let mut headers = HeaderMap::new();
    headers.insert(protocol::HEADER_RUN_ID, run.id.as_str());
    headers.insert(protocol::HEADER_STEP, "9");
    let node = json!({ "nodeId": format!("{}:9", run.id), "step": 9, "taskId": "forged" });
    headers.insert("Tresle-Node", node.to_string().as_str());
    w.publish(
        protocol::task_subject(&w.project, add.id(), add.version()),
        headers,
        &json!({ "input": { "a": 2, "b": 3 } }),
        &protocol::step_message_id(&w.project, &run.id, 0),
    )
    .await;

    let result = run.result(0).await;
    assert_eq!(result["input"], json!({ "a": 2, "b": 3 }));
    assert_eq!(result["output"], json!({ "value": 5 }));
    assert_eq!(result["node"]["taskId"], json!(add.id()));
    run.assert_no_result(9, Duration::ZERO).await;
}
