use crate::common::{Counter, World, counted, ok};
use serde_json::json;
use std::time::Duration;
use tresle_worker::{Project, TaskRef, Worker, protocol};

#[tokio::test]
async fn a_worker_gets_only_the_messages_for_its_task_version() {
    let w = World::new().await;
    let v2_calls = Counter::default();
    let v2 = w.task_version("echo", 2, counted(&v2_calls, |v: i64| v + 200));
    w.worker([v2.registration(1)]).await;
    let v1_ref = TaskRef::<i64, i64>::new(w.id("echo"), 1).unwrap();

    let run = w.trigger(&v1_ref, 1).await;
    run.assert_no_result(0, Duration::from_millis(500)).await;
    assert_eq!(v2_calls.get(), 0);

    let v1 = w.task_version("echo", 1, ok(|v: i64| v + 100));
    w.worker([v1.registration(1)]).await;
    assert_eq!(run.output::<i64>(0).await, 101);
    assert_eq!(run.result(0).await["node"]["taskVersion"], 1);
    assert_eq!(v2_calls.get(), 0);
}

#[tokio::test]
async fn a_workflow_run_keeps_the_task_versions_of_its_plan() {
    let w = World::new().await;
    let first = w.task("first", ok(|v: i64| v + 1));
    let second_v1 = w.task_version("second", 1, ok(|v: i64| v + 10));
    let wf = w.workflow("wf", &first).then(&second_v1);
    w.worker([wf.clone().registration(), first.registration(1)])
        .await;

    let v2_calls = Counter::default();
    let second_v2 = w.task_version("second", 2, counted(&v2_calls, |v: i64| v + 20));
    let wf_v2 = w
        .workflow("wf", &w.task("first", ok(|v: i64| v)))
        .then(&second_v2);
    w.worker([wf_v2.registration(), second_v2.registration(1)])
        .await;

    let run = w.trigger(&wf, 0).await;
    assert_eq!(
        run.result(0).await["node"]["workflowVersion"],
        json!(wf.version())
    );
    run.assert_no_result(1, Duration::from_millis(500)).await;
    let queued = run
        .read(
            protocol::TASKS_STREAM,
            &protocol::task_subject(&w.project, second_v1.id(), 1),
        )
        .await;
    assert!(queued.is_some(), "step 1 waits on the v1 subject");

    w.worker([second_v1.registration(1)]).await;
    assert_eq!(run.output::<i64>(1).await, 11);
    assert_eq!(run.result(1).await["node"]["taskVersion"], 1);
    assert_eq!(v2_calls.get(), 0);
}

#[tokio::test]
async fn a_worker_without_the_workflow_starts_a_run_of_a_new_workflow_version() {
    let w = World::new().await;
    let first = w.task("first", ok(|v: i64| v + 1));
    let second_v1 = w.task_version("second", 1, ok(|v: i64| v + 10));
    let second_v2 = w.task_version("second", 2, ok(|v: i64| v + 20));
    let wf_v1 = w.workflow("wf", &first).then(&second_v1);
    let wf_v2 = w.workflow("wf", &first).then(&second_v2);
    assert_ne!(wf_v1.version(), wf_v2.version());
    w.worker([
        wf_v1.registration(),
        first.registration(1),
        second_v1.registration(1),
    ])
    .await;
    w.worker([wf_v2.clone().registration(), second_v2.registration(1)])
        .await;

    let run = w.trigger(&wf_v2, 0).await;

    assert_eq!(run.output::<i64>(1).await, 21);
    let node = &run.result(1).await["node"];
    assert_eq!(node["taskVersion"], 2);
    assert_eq!(node["workflowVersion"], json!(wf_v2.version()));
}

#[tokio::test]
async fn a_workflow_start_rejects_a_first_task_with_a_different_version() {
    let w = World::new().await;
    let first_v1 = w.task_version("first", 1, ok(|v: i64| v));
    let calls = Counter::default();
    let first_v2 = w.task_version("first", 2, counted(&calls, |v: i64| v));
    let wf = w.workflow("wf", &first_v1);
    w.worker([wf.clone().registration(), first_v2.clone().registration(1)])
        .await;

    let run = w.run(&w.id("run"));
    w.publish(
        protocol::task_subject(&w.project, first_v2.id(), 2),
        protocol::trigger_headers(&run.id, Some((wf.id(), &wf.version()))),
        &json!({ "input": 0 }),
        &protocol::step_message_id(&w.project, &run.id, 0),
    )
    .await;

    w.assert_idle(first_v2.id(), 2).await;
    run.assert_no_result(0, Duration::from_millis(300)).await;
    assert_eq!(calls.get(), 0);
}

#[tokio::test]
async fn a_worker_rejects_version_zero() {
    let w = World::new().await;
    let task = w.task_version("zero", 0, ok(|v: i64| v));
    let error = Worker::new(
        crate::common::config(),
        vec![
            Project::new(
                &w.project,
                crate::common::connection(),
                vec![task.registration(1)],
            )
            .unwrap(),
        ],
    )
    .start()
    .await
    .err()
    .expect("version 0 fails");
    assert!(
        error.to_string().contains("version must be at least 1"),
        "{error}"
    );
}
