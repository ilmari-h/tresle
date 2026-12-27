use super::{Follow, Live, Loaded, Runs};
use crate::api::{Api, RunStatus, RunSummary};
use std::{net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;
use tresle_server::{
    Server, ServerError,
    auth::{Keys, Role},
};
use tresle_worker::{
    Client, ConnectionConfig, Project, ProjectId, StreamMode, Task, TaskContext, TaskError, Worker,
    WorkerConfig, Workflow,
};

struct Echo;

impl Task for Echo {
    const ID: &'static str = "echo";
    const VERSION: u32 = 1;
    type Input = i64;
    type Output = i64;
    type Deps = ();

    async fn run((): (), input: i64, _: TaskContext) -> Result<i64, TaskError> {
        Ok(input)
    }
}

fn connection() -> ConnectionConfig {
    ConnectionConfig {
        servers: vec![std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into())],
        stream_mode: Some(StreamMode::Create),
        ..Default::default()
    }
}

struct Running {
    address: SocketAddr,
    stop: CancellationToken,
    task: JoinHandle<Result<(), ServerError>>,
}

impl Running {
    async fn start(project: &ProjectId, pem: &str, address: &str) -> Self {
        let server = Server::builder()
            .signing_key(Keys::from_pem(pem).unwrap())
            .project_with_nats_store(project.clone(), connection())
            .build()
            .await
            .unwrap();
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let task = tokio::spawn(server.serve(listener, stop.clone()));
        Self {
            address,
            stop,
            task,
        }
    }

    async fn stop(self) {
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
    }
}

async fn wait_for(
    follow: &mut Follow<Vec<RunSummary>>,
    what: &str,
    done: impl Fn(&Loaded<Vec<RunSummary>>) -> bool,
) {
    timeout(Duration::from_secs(10), async {
        while !done(&follow.latest()) {
            follow.changed().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn has(run_id: &str, status: RunStatus) -> impl Fn(&Loaded<Vec<RunSummary>>) -> bool {
    move |loaded| {
        matches!(loaded, Loaded::Data(runs)
            if runs.iter().any(|run| run.run_id == run_id && run.status == status))
    }
}

#[tokio::test]
async fn the_live_runs_are_the_same_as_the_runs_of_the_api() {
    let project = ProjectId::try_from(format!("cli-{}", crate::style::now_ms())).unwrap();
    let client = Client::connect(project.clone(), connection())
        .await
        .unwrap();
    let pem = Keys::generate_pem().unwrap();
    let server = Running::start(&project, &pem, "127.0.0.1:0").await;
    let address = server.address.to_string();
    let hour = Duration::from_secs(3600);
    let (token, _) = Keys::from_pem(&pem)
        .unwrap()
        .mint(Role::Project, Some(project.clone()), hour)
        .unwrap();
    let api = Api::new(&format!("http://{address}"), Some(token));

    let old = client.trigger(&Echo, 1).await.unwrap().run_id;
    let live = Live::start(&api);
    let view = Runs {
        api: api.clone(),
        limit: 100,
    };
    let mut follow = Follow::start(&live, view);
    wait_for(&mut follow, "the old run", has(&old, RunStatus::Queued)).await;
    let new = client.trigger(&Echo, 2).await.unwrap().run_id;
    wait_for(&mut follow, "the new run", has(&new, RunStatus::Queued)).await;

    let workflow = Workflow::new("flow", Echo).unwrap().then(Echo);
    let registered = Project::new(&project, connection())
        .unwrap()
        .task(Echo, (), 1)
        .workflow(workflow.clone());
    let worker = Worker::new(WorkerConfig::default(), vec![registered])
        .start()
        .await
        .unwrap();
    let flow = client.trigger(&workflow, 3).await.unwrap().run_id;
    for run_id in [&old, &new, &flow] {
        wait_for(&mut follow, "a result", has(run_id, RunStatus::Completed)).await;
    }
    let from_events = serde_json::to_value(follow.latest().data().unwrap()).unwrap();
    let from_api = serde_json::to_value(api.runs(100).await.unwrap()).unwrap();
    assert_eq!(from_events, from_api);

    server.stop().await;
    let lost = |loaded: &Loaded<_>| matches!(loaded, Loaded::Failed(_, Some(_)));
    wait_for(&mut follow, "the lost connection", lost).await;
    let missed = client.trigger(&Echo, 4).await.unwrap().run_id;
    let server = Running::start(&project, &pem, &address).await;
    wait_for(
        &mut follow,
        "the missed run",
        has(&missed, RunStatus::Completed),
    )
    .await;

    worker.stop().await.unwrap();
    server.stop().await;
}
