use serde_json::Value;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;
use tresle_server::Server;
use tresle_worker::{
    ConnectionConfig, Project, ProjectId, StreamMode, Task, TaskError, Worker, WorkerConfig,
    Workflow,
};

fn connection() -> ConnectionConfig {
    ConnectionConfig {
        servers: vec![std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into())],
        stream_mode: Some(StreamMode::Create),
        ..Default::default()
    }
}

async fn get(address: std::net::SocketAddr, path: &str) -> Value {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    serde_json::from_str(body).unwrap()
}

#[tokio::test]
async fn the_api_lists_the_live_workers_and_the_projects() {
    let suffix = nanoid::nanoid!(8, &nanoid::alphabet::SAFE[2..]).to_lowercase();
    let project = ProjectId::try_from(format!("api-{suffix}")).unwrap();
    let server = Server::builder()
        .project_with_nats_store(project.clone(), connection())
        .build()
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let serving = tokio::spawn(server.serve(listener, stop.clone()));

    let task = Task::new(
        format!("echo-{suffix}"),
        2,
        (),
        |(), input: i64, _| async move { Ok::<_, TaskError>(input) },
    )
    .unwrap();
    let workflow = Workflow::new(format!("flow-{suffix}"), task.reference()).unwrap();
    let worker = Worker::new(
        WorkerConfig::default(),
        vec![
            Project::new(
                &project,
                connection(),
                vec![
                    workflow.clone().registration(),
                    task.clone().registration(4),
                ],
            )
            .unwrap(),
        ],
    )
    .start()
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let workers = loop {
        let workers = get(address, "/api/workers").await;
        let ours: Vec<Value> = workers["workers"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|worker| worker["projects"][0]["projectId"] == project.as_str())
            .cloned()
            .collect();
        if !ours.is_empty() || tokio::time::Instant::now() > deadline {
            break ours;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(workers.len(), 1, "{workers:?}");
    assert_eq!(workers[0]["sdk"], "rust");
    let registered = &workers[0]["projects"][0];
    assert_eq!(registered["tasks"][0]["taskId"], task.id().as_str());
    assert_eq!(registered["tasks"][0]["version"], 2);
    assert_eq!(registered["tasks"][0]["concurrency"], 4);
    assert_eq!(
        registered["workflows"][0]["version"],
        workflow.version().as_str()
    );

    let projects = get(address, "/api/projects").await;
    let ours = &projects["projects"][0];
    assert_eq!(ours["projectId"], project.as_str());
    assert_eq!(ours["workers"], 1);
    assert_eq!(ours["tasks"][0]["taskId"], task.id().as_str());
    assert_eq!(ours["tasks"][0]["version"], 2);
    assert_eq!(ours["tasks"][0]["workers"], 1);
    assert_eq!(ours["workflows"][0]["workflowId"], workflow.id().as_str());
    assert_eq!(
        ours["workflows"][0]["versions"][0],
        workflow.version().as_str()
    );

    worker.stop().await.unwrap();
    let workers = get(address, "/api/workers").await;
    assert!(
        !workers["workers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|worker| worker["projects"][0]["projectId"] == project.as_str()),
        "a stopped worker is gone: {workers}"
    );
    stop.cancel();
    serving.await.unwrap().unwrap();
}
