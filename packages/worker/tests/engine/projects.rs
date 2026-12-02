use crate::common::{World, config, connection};
use tresle_worker::{Client, Project, ProjectId, RunId, Task, TaskContext, TaskError};

fn tagged(id: &str, tag: &'static str) -> Task<i64, String> {
    Task::new(
        id,
        1,
        (),
        move |(), input: i64, context: TaskContext| async move {
            Ok::<_, TaskError>(format!("{tag}:{}:{input}", context.project_id))
        },
    )
    .unwrap()
}

#[tokio::test]
async fn one_worker_keeps_two_projects_with_the_same_ids_apart() {
    let w = World::new().await;
    let alpha = ProjectId::try_from(format!("{}-alpha", w.project)).unwrap();
    let beta = ProjectId::try_from(format!("{}-beta", w.project)).unwrap();
    let task_id = w.id("echo");
    w.worker_for(
        config(),
        vec![
            Project::new(
                &alpha,
                connection(),
                vec![tagged(&task_id, "a").registration(1)],
            )
            .unwrap(),
            Project::new(
                &beta,
                connection(),
                vec![tagged(&task_id, "b").registration(1)],
            )
            .unwrap(),
        ],
    )
    .await;

    let task = tagged(&task_id, "client");
    let run_id = RunId::try_from(w.id("run")).unwrap();
    let mut outputs = Vec::new();
    for (project, input) in [(&alpha, 1), (&beta, 2)] {
        let client = Client::connect(project.clone(), connection())
            .await
            .unwrap();
        let triggered = client
            .trigger_with_run_id(&task, input, run_id.clone())
            .await
            .unwrap();
        assert!(
            triggered.enqueued,
            "project {project} enqueues the same run ID"
        );
        let mut run = w.run(run_id.as_str());
        run.project = project.clone();
        outputs.push(run.output::<String>(0).await);
    }

    assert_eq!(outputs, [format!("a:{alpha}:1"), format!("b:{beta}:2")]);
}

#[test]
fn a_project_id_cannot_contain_the_consumer_name_separator() {
    assert!(Project::new("billing_eu", connection(), vec![]).is_err());
}
