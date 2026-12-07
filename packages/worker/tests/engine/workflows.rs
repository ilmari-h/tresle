use crate::common::{Counter, WorkflowRegistration, World, counted, ok};
use serde_json::{Value, json};
use std::time::Duration;
use tresle_worker::{RunId, protocol};

#[tokio::test]
async fn a_two_step_workflow_passes_the_output_of_step_0_to_step_1() {
    let w = World::new().await;
    let sum = w.task("sum", |input: Value, _| async move {
        let sum = input["a"].as_i64().unwrap() + input["b"].as_i64().unwrap();
        Ok(json!({ "someNumber": sum }))
    });
    let seen = w.task("seen", |input: Value, _| async move {
        Ok(input["someNumber"].clone())
    });
    let wf = w.workflow("wf", &sum).then(&seen);
    w.worker([
        wf.clone().registration(),
        sum.clone().registration(1),
        seen.clone().registration(1),
    ])
    .await;

    let run = w.trigger(&wf, json!({ "a": 1, "b": 2 })).await;
    let id = run.id.to_string();

    let first = run.result(0).await;
    assert_eq!(first["output"], json!({ "someNumber": 3 }));
    assert_eq!(
        first["node"],
        json!({ "nodeId": format!("{id}:0"), "step": 0, "taskId": sum.id(),
                "taskVersion": 1, "workflowVersion": wf.version(), "parentWorkflowId": wf.id(), "workflowPath": [wf.id()] })
    );
    let second = run.result(1).await;
    assert_eq!(second["output"], 3);
    assert_eq!(
        second["node"],
        json!({ "nodeId": format!("{id}:1"), "step": 1, "taskId": seen.id(),
                "taskVersion": 1, "workflowVersion": wf.version(), "parentWorkflowId": wf.id(), "workflowPath": [wf.id()],
                "parentNodeId": format!("{id}:0") })
    );

    let receipt = run.receipt(0).await;
    assert_eq!(receipt["status"], "completed");
    for field in ["input", "output", "resultKey"] {
        assert!(
            receipt.get(field).is_none(),
            "the receipt has {field}: {receipt}"
        );
    }

    let definition = w
        .registered(&wf)
        .await
        .expect("the worker registers the workflow");
    assert_eq!(definition["workflowId"], json!(wf.id()));
    assert_eq!(definition["version"], json!(wf.version()));
    assert_eq!(definition["steps"][0]["taskId"], json!(sum.id()));
    assert_eq!(definition["steps"][1]["taskId"], json!(seen.id()));

    let started = run.event(&format!("{}:workflow_started", wf.id())).await;
    assert_eq!(started["input"], json!({ "a": 1, "b": 2 }));
    let task_started = run.event("0:1:task_started").await;
    assert_eq!(task_started["node"]["taskId"], json!(sum.id()));
    assert_eq!(task_started["input"], json!({ "a": 1, "b": 2 }));
    run.event(&format!("{}:workflow_completed", wf.id())).await;
}

#[tokio::test]
async fn workflows_compose_multiple_levels_deep() {
    let w = World::new().await;
    let tasks: Vec<_> = (0..5)
        .map(|i| w.task(&format!("nested-{i}"), ok(|v: i64| v + 1)))
        .collect();
    let mut level = w.workflow("level-1", &tasks[0]);
    for (i, task) in tasks.iter().enumerate().skip(1) {
        level = w.workflow(&format!("level-{}", i + 1), level).then(task);
    }
    let mut registrations = vec![level.clone().registration()];
    registrations.extend(tasks.iter().map(|task| task.clone().registration(1)));
    w.worker(registrations).await;

    let run = w.trigger(&level, 0).await;

    for (step, task) in tasks.iter().enumerate() {
        let node = &run.result(step as u32).await["node"];
        let path: Vec<String> = (step + 1..=5)
            .rev()
            .map(|l| w.id(&format!("level-{l}")))
            .collect();
        assert_eq!(node["taskId"], json!(task.id()));
        assert_eq!(
            node["parentWorkflowId"],
            json!(w.id(&format!("level-{}", step + 1)))
        );
        assert_eq!(node["workflowPath"], json!(path));
    }
    assert_eq!(run.output::<i64>(4).await, 5);
    assert_eq!(
        w.client.get_history(run.id.as_str(), 4).await.unwrap(),
        Some(run.result(4).await)
    );
}

#[tokio::test]
async fn a_root_registration_includes_repeated_child_workflows() {
    let w = World::new().await;
    let increment = w.task("increment", ok(|v: i64| v + 1));
    let child = w.workflow("child", &increment);
    let root = w.workflow("root", &child).then(&child);
    w.worker([root.clone().registration(), increment.registration(1)])
        .await;

    let run = w.trigger(&root, 0).await;

    assert_eq!(run.output::<i64>(1).await, 2);
    let node = &run.result(1).await["node"];
    assert_eq!(node["parentWorkflowId"], json!(child.id()));
    assert_eq!(node["workflowPath"], json!([root.id(), child.id()]));
}

#[tokio::test]
async fn a_repeated_first_task_does_not_restart_its_workflow() {
    let w = World::new().await;
    let calls = Counter::default();
    let increment = w.task("increment", counted(&calls, |value: i64| value + 1));
    let wf = w
        .workflow("repeat", &increment)
        .then(&increment)
        .then(&increment);
    w.worker([wf.clone().registration(), increment.registration(1)])
        .await;

    let run = w.trigger(&wf, 0).await;

    assert_eq!(run.output::<i64>(2).await, 3);
    assert_eq!(calls.get(), 3);
}

#[tokio::test]
async fn a_workflow_start_rejects_a_task_that_is_not_the_registered_first_task() {
    let w = World::new().await;
    let first = w.task("expected", ok(|v: i64| v));
    let calls = Counter::default();
    let wrong = w.task("wrong", counted(&calls, |value: i64| value));
    let wf = w.workflow("checked", &first);
    w.worker([wf.clone().registration(), wrong.clone().registration(1)])
        .await;

    let run = w.run(&w.id("run"));
    w.publish(
        protocol::task_subject(&w.project, wrong.id(), wrong.version()),
        protocol::trigger_headers(&run.id, Some((wf.id(), &wf.version()))),
        &json!({ "input": 0 }),
        &protocol::step_message_id(&w.project, &run.id, 0),
    )
    .await;

    w.assert_idle(wrong.id(), wrong.version()).await;
    run.assert_no_result(0, Duration::from_millis(300)).await;
    assert_eq!(calls.get(), 0);
}

#[tokio::test]
async fn the_client_cannot_trigger_a_workflow_definition_that_no_worker_registers() {
    let w = World::new().await;
    let first = w.task("first", ok(|v: i64| v + 1));
    let registered_next = w.task("registered", ok(|v: i64| v + 10));
    let calls = Counter::default();
    let client_next = w.task("client", counted(&calls, |value: i64| value + 100));
    let registered = w.workflow("plan", &first).then(&registered_next);
    let client_defined = w.workflow("plan", &first).then(&client_next);
    w.worker([
        registered.registration(),
        first.registration(1),
        registered_next.clone().registration(1),
        client_next.registration(1),
    ])
    .await;

    let error = w
        .client
        .trigger(&client_defined, 1)
        .await
        .expect_err("an unregistered definition fails");
    assert!(error.to_string().contains("is not registered"), "{error}");
    assert!(w.registered(&client_defined).await.is_none());
    assert_eq!(calls.get(), 0);
}

#[tokio::test]
async fn a_worker_drops_a_raw_start_for_an_unregistered_workflow_version() {
    let w = World::new().await;
    let calls = Counter::default();
    let first = w.task("first", counted(&calls, |v: i64| v));
    let wf = w.workflow("wf", &first);
    w.worker([wf.clone().registration(), first.clone().registration(1)])
        .await;

    let run = w.run(&w.id("run"));
    let unknown = "0123456789abcdef".parse().unwrap();
    w.publish(
        protocol::task_subject(&w.project, first.id(), first.version()),
        protocol::trigger_headers(&run.id, Some((wf.id(), &unknown))),
        &json!({ "input": 0 }),
        &protocol::step_message_id(&w.project, &run.id, 0),
    )
    .await;

    w.assert_idle(first.id(), first.version()).await;
    run.assert_no_result(0, Duration::from_millis(300)).await;
    assert_eq!(calls.get(), 0);
}

#[tokio::test]
async fn a_reused_run_id_does_not_continue_a_different_workflow() {
    let w = World::new().await;
    let first = w.task("first", ok(|v: i64| v + 1));
    let calls = Counter::default();
    let other_next = w.task("other-next", counted(&calls, |v: i64| v));
    let wf = w.workflow("wf", &first);
    let other = w.workflow("other", &first).then(&other_next);
    w.worker([
        wf.clone().registration(),
        other.clone().registration(),
        first.clone().registration(1),
        other_next.registration(1),
    ])
    .await;
    let run = w.trigger(&wf, 1).await;
    assert_eq!(run.output::<i64>(0).await, 2);

    // A new message ID simulates a trigger after the duplicate window.
    w.publish(
        protocol::task_subject(&w.project, first.id(), first.version()),
        protocol::trigger_headers(&run.id, Some((other.id(), &other.version()))),
        &json!({ "input": 1 }),
        &format!(
            "{}:again",
            protocol::step_message_id(&w.project, &run.id, 0)
        ),
    )
    .await;

    w.assert_idle(first.id(), first.version()).await;
    run.assert_no_result(1, Duration::from_millis(300)).await;
    assert_eq!(calls.get(), 0);
}

#[tokio::test]
async fn a_step_waits_until_a_worker_registers_its_task() {
    let w = World::new().await;
    let first = w.task("first", ok(|v: i64| v + 1));
    let second = w.task("second", ok(|v: i64| v + 1));
    let wf = w.workflow("wf", &first).then(&second);
    w.worker([wf.clone().registration(), first.registration(1)])
        .await;

    let run = w.trigger(&wf, 0).await;
    run.result(0).await;
    run.assert_no_result(1, Duration::from_millis(500)).await;
    let queued = run
        .read(
            protocol::TASKS_STREAM,
            &protocol::task_subject(&w.project, second.id(), second.version()),
        )
        .await;
    assert_eq!(queued, Some(Value::Null), "a continuation carries no input");

    w.worker([second.registration(1)]).await;
    assert_eq!(run.output::<i64>(1).await, 2);
}

#[tokio::test]
async fn a_workflow_step_waits_for_its_predecessor_result() {
    let w = World::new().await;
    let calls = Counter::default();
    let first = w.task("first", ok(|v: i64| v));
    let second = w.task("second", counted(&calls, |value: i64| value));
    let wf = w.workflow("wf", &first).then(&second);
    w.worker([wf.clone().registration(), second.clone().registration(1)])
        .await;

    let run_id = RunId::try_from(w.id("run")).unwrap();
    w.publish(
        protocol::task_subject(&w.project, second.id(), second.version()),
        protocol::workflow_step_headers(&run_id, wf.id(), &wf.version(), 1),
        &Value::Null,
        &protocol::step_message_id(&w.project, &run_id, 1),
    )
    .await;

    let run = w.run(run_id.as_str());
    run.assert_no_result(1, Duration::from_millis(300)).await;
    assert_eq!(calls.get(), 0);
}
