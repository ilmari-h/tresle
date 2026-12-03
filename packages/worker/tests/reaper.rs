mod common;

use common::{World, serial};
use serde_json::{Value, json};
use std::time::Duration;
use tresle_worker::RetryPolicy;

fn two_attempts() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 2,
        ..Default::default()
    }
}

#[tokio::test]
async fn a_worker_that_starts_later_reaps_an_advisory_sent_while_no_worker_ran() {
    let _serial = serial().await;
    let w = World::new().await;
    let crashy = w
        .task("crashy", |_: Value, _| async { Ok(()) })
        .retry(two_attempts());
    w.worker([crashy.clone().registration(1)]).await;
    w.stop_all().await;

    let run = w.trigger(&crashy, Value::Null).await;
    w.exhaust(crashy.id(), crashy.version(), 2).await;
    run.assert_no_result(0, Duration::from_millis(300)).await;

    let other = w.task("other", |_: Value, _| async { Ok(()) });
    w.worker([other.registration(1)]).await;

    assert_eq!(run.error(0).await["name"], "MaxDeliveriesExceeded");
    assert_eq!(run.result(0).await["attempt"], 2);
    w.assert_idle(crashy.id(), crashy.version()).await;
}

#[tokio::test]
async fn an_exhausted_first_workflow_task_fails_step_0_and_the_workflow() {
    let _serial = serial().await;
    let w = World::new().await;
    let step = w
        .task("step", |_: Value, _| async { Ok(()) })
        .retry(two_attempts());
    let wf = w.workflow("wf", &step);
    w.worker([wf.clone().registration(), step.clone().registration(1)])
        .await;
    w.stop_all().await;

    let run = w.trigger(&wf, Value::Null).await;
    w.exhaust(step.id(), step.version(), 2).await;
    let other = w.task("other", |_: Value, _| async { Ok(()) });
    w.worker([other.registration(1)]).await;

    assert_eq!(run.error(0).await["name"], "MaxDeliveriesExceeded");
    let failed = run.event(&format!("{}:workflow_failed", wf.id())).await;
    assert_eq!(failed["failedNodeId"], json!(format!("{}:0", run.id)));
}
