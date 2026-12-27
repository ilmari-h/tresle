use futures_util::StreamExt;
use serde_json::{Value, json};
use std::time::{Duration, SystemTime};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Message, client::IntoClientRequest, protocol::frame::coding::CloseCode},
};
use tokio_util::sync::CancellationToken;
use tresle_server::{
    Server, ServerError,
    auth::{Keys, Role},
};
use tresle_worker::{
    Client, ConnectionConfig, Project, ProjectId, RunningWorker, StreamMode, Task, TaskContext,
    TaskError, Worker, WorkerConfig, Workflow,
};

struct Echo;

impl Task for Echo {
    const ID: &'static str = "echo";
    const VERSION: u32 = 2;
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

struct Fixture {
    suffix: String,
    project: ProjectId,
    address: std::net::SocketAddr,
    /// A project token of `project`.
    token: String,
    admin: String,
    stop: CancellationToken,
    serving: tokio::task::JoinHandle<Result<(), ServerError>>,
}

impl Fixture {
    async fn start(tokens_valid_after: Option<SystemTime>) -> Self {
        let suffix = nanoid::nanoid!(8, &nanoid::alphabet::SAFE[2..]).to_lowercase();
        let project = ProjectId::try_from(format!("api-{suffix}")).unwrap();
        // Creates the streams, so that the routes find them also with no worker.
        Client::connect(project.clone(), connection())
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        Self::serve(suffix, project, tokens_valid_after).await
    }

    /// Stops the server, then starts a new one for the same project.
    async fn restart(self) -> Self {
        let (suffix, project) = (self.suffix.clone(), self.project.clone());
        self.stop().await;
        Self::serve(suffix, project, None).await
    }

    async fn serve(
        suffix: String,
        project: ProjectId,
        tokens_valid_after: Option<SystemTime>,
    ) -> Self {
        let pem = Keys::generate_pem().unwrap();
        let minter = Keys::from_pem(&pem).unwrap();
        let mut builder = Server::builder()
            .signing_key(Keys::from_pem(&pem).unwrap())
            .project_with_nats_store(project.clone(), connection());
        if let Some(after) = tokens_valid_after {
            builder = builder.tokens_valid_after(project.clone(), after);
        }
        let server = builder.build().await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let serving = tokio::spawn(server.serve(listener, stop.clone()));
        let hour = Duration::from_secs(3600);
        let (token, _) = minter
            .mint(Role::Project, Some(project.clone()), hour)
            .unwrap();
        let (admin, _) = minter.mint(Role::Admin, None, hour).unwrap();
        Self {
            suffix,
            project,
            address,
            token,
            admin,
            stop,
            serving,
        }
    }

    /// The status and the JSON body.
    async fn call(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (u16, Value) {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let body = body.map(|body| body.to_string()).unwrap_or_default();
        let auth = token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        let status = head[9..12].parse().unwrap();
        (status, serde_json::from_str(body).unwrap_or(Value::Null))
    }

    async fn get(&self, path: &str) -> Value {
        let (status, body) = self.call("GET", path, Some(&self.token), None).await;
        assert_eq!(status, 200, "GET {path}: {body}");
        body
    }

    async fn websocket(&self, token: &str) -> WebSocketStream<MaybeTlsStream<TcpStream>> {
        let mut request = format!("ws://{}/ws", self.address)
            .into_client_request()
            .unwrap();
        let token = format!("Bearer {token}").parse().unwrap();
        request.headers_mut().insert("Authorization", token);
        tokio_tungstenite::connect_async(request).await.unwrap().0
    }

    async fn completed_run(&self, run_id: &str) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            // 404 until the server gets a run that a client triggered directly in NATS.
            let path = format!("/api/runs/{run_id}");
            let (_, run) = self.call("GET", &path, Some(&self.token), None).await;
            if run["status"] == "completed" {
                return run;
            }
            assert!(tokio::time::Instant::now() < deadline, "{run}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn worker(&self, register: impl FnOnce(Project) -> Project) -> RunningWorker {
        Worker::new(
            WorkerConfig::default(),
            vec![register(Project::new(&self.project, connection()).unwrap())],
        )
        .start()
        .await
        .unwrap()
    }

    async fn stop(self) {
        self.stop.cancel();
        self.serving.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn the_api_lists_the_live_workers_and_the_tasks_of_the_token() {
    let f = Fixture::start(None).await;
    let workflow = Workflow::new(format!("flow-{}", f.suffix), Echo).unwrap();
    let worker = f
        .worker(|project| project.workflow(workflow.clone()).task(Echo, (), 4))
        .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let workers = loop {
        let workers = f.get("/api/workers").await["workers"]
            .as_array()
            .unwrap()
            .clone();
        if !workers.is_empty() || tokio::time::Instant::now() > deadline {
            break workers;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(workers.len(), 1, "{workers:?}");
    let registered = &workers[0];
    assert_eq!(registered["tasks"][0]["taskId"], Echo::ID);
    assert_eq!(registered["tasks"][0]["concurrency"], 4);
    assert_eq!(
        registered["workflows"][0]["version"],
        workflow.version().as_str()
    );

    let tasks = f.get("/api/tasks").await["tasks"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(tasks.len(), 1, "{tasks:?}");
    assert_eq!(tasks[0]["taskId"], Echo::ID);
    assert_eq!(tasks[0]["version"], Echo::VERSION);
    assert_eq!(tasks[0]["pending"], 0);
    assert_eq!(tasks[0]["inProgress"], 0);
    assert_eq!(tasks[0]["workers"], 1);

    worker.stop().await.unwrap();
    f.stop().await;
}

#[tokio::test]
async fn each_route_checks_the_token() {
    let f = Fixture::start(None).await;
    for path in [
        "/api/workers",
        "/api/tasks",
        "/api/runs",
        "/api/runs/x",
        "/ws",
    ] {
        let (status, _) = f.call("GET", path, None, None).await;
        assert_eq!(status, 401, "GET {path} with no token");
        let (status, _) = f.call("GET", path, Some("a.b.c"), None).await;
        assert_eq!(status, 401, "GET {path} with an invalid token");
        let (status, _) = f.call("GET", path, Some(&f.admin), None).await;
        assert_eq!(status, 403, "GET {path} with an admin token");
    }
    let (status, _) = f
        .call(
            "POST",
            "/api/tokens",
            Some(&f.token),
            Some(json!({ "project": f.project })),
        )
        .await;
    assert_eq!(status, 403, "a project token cannot mint");
    f.stop().await;
}

#[tokio::test]
async fn an_admin_token_mints_a_project_token() {
    let f = Fixture::start(None).await;
    let (status, minted) = f
        .call(
            "POST",
            "/api/tokens",
            Some(&f.admin),
            Some(json!({ "project": f.project, "ttl": "1h" })),
        )
        .await;
    assert_eq!(status, 200, "{minted}");
    assert!(minted["expiresAt"].as_str().is_some());
    let token = minted["token"].as_str().unwrap();
    let (status, _) = f.call("GET", "/api/tasks", Some(token), None).await;
    assert_eq!(status, 200);

    let (status, _) = f
        .call(
            "POST",
            "/api/tokens",
            Some(&f.admin),
            Some(json!({ "project": "no-such-project" })),
        )
        .await;
    assert_eq!(status, 400);
    f.stop().await;
}

#[tokio::test]
async fn tokens_valid_after_rejects_older_tokens() {
    let f = Fixture::start(Some(SystemTime::now() + Duration::from_secs(3600))).await;
    let (status, _) = f.call("GET", "/api/tasks", Some(&f.token), None).await;
    assert_eq!(status, 401);
    f.stop().await;
}

#[tokio::test]
async fn a_client_triggers_and_reads_a_run_through_the_api() {
    let f = Fixture::start(None).await;
    let worker = f.worker(|project| project.task(Echo, (), 1)).await;

    let body = json!({
        "task": { "id": Echo::ID, "version": Echo::VERSION },
        "input": 5,
        "idempotency": { "key": "five", "ttlMs": 60_000 },
    });
    let (status, first) = f
        .call("POST", "/api/runs", Some(&f.token), Some(body.clone()))
        .await;
    assert_eq!((status, &first["enqueued"]), (200, &json!(true)), "{first}");
    let (_, second) = f
        .call("POST", "/api/runs", Some(&f.token), Some(body))
        .await;
    assert_eq!(second["runId"], first["runId"]);
    assert_eq!(second["enqueued"], false);

    let client = Client::connect_api(&format!("http://{}", f.address), &f.token).unwrap();
    assert_eq!(client.project(), &f.project);
    let run_id = client.trigger(&Echo, 7).await.unwrap().run_id;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let record = loop {
        if let Some(record) = client.get_history(&run_id, 0).await.unwrap() {
            break record;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no result for {run_id}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        (record["status"].as_str(), &record["output"]),
        (Some("completed"), &json!(7))
    );
    let full = f.completed_run(&run_id).await;
    assert_eq!(full["tasks"][0]["output"], json!(7), "{full}");
    let light = f.get(&format!("/api/runs/{run_id}?outputs=false")).await;
    assert_eq!(
        (
            &light["status"],
            &light["tasks"][0]["input"],
            light["tasks"][0].get("output")
        ),
        (&json!("completed"), &json!(7), None),
        "{light}"
    );

    let (status, _) = f
        .call(
            "GET",
            &format!("/api/runs/{run_id}/steps/9"),
            Some(&f.token),
            None,
        )
        .await;
    assert_eq!(status, 404);

    worker.stop().await.unwrap();
    f.stop().await;
}

#[tokio::test]
async fn a_run_with_no_worker_is_queued() {
    let f = Fixture::start(None).await;
    let body = json!({ "task": { "id": Echo::ID, "version": Echo::VERSION }, "input": 3 });
    let (status, triggered) = f
        .call("POST", "/api/runs", Some(&f.token), Some(body))
        .await;
    assert_eq!(status, 200, "{triggered}");
    let run_id = triggered["runId"].as_str().unwrap();

    let run = f.get(&format!("/api/runs/{run_id}")).await;
    assert_eq!(
        (
            run["status"].as_str(),
            run["workflowId"].as_str(),
            &run["input"]
        ),
        (Some("queued"), Some(Echo::ID), &json!(3)),
        "{run}"
    );
    let listed = f.get("/api/runs").await;
    assert_eq!(listed["runs"][0]["runId"], run_id, "{listed}");
    assert_eq!(listed["runs"][0]["status"], "queued", "{listed}");

    let f = f.restart().await;
    let run = f.get(&format!("/api/runs/{run_id}")).await;
    assert_eq!(run["status"], "queued", "{run}");
    let worker = f.worker(|project| project.task(Echo, (), 1)).await;
    f.completed_run(run_id).await;
    worker.stop().await.unwrap();
    f.stop().await;
}

#[tokio::test]
async fn the_run_list_has_the_stored_runs_and_each_new_run() {
    let f = Fixture::start(None).await;
    let workflow = Workflow::new(format!("flow-{}", f.suffix), Echo)
        .unwrap()
        .then(Echo);
    let worker = f
        .worker(|project| project.workflow(workflow.clone()).task(Echo, (), 1))
        .await;
    let client = Client::connect(f.project.clone(), connection())
        .await
        .unwrap();
    let ids = |list: &Value| -> Vec<String> {
        list["runs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|run| run["runId"].as_str().unwrap().to_owned())
            .collect()
    };

    let first = client.trigger(&workflow, 1).await.unwrap().run_id;
    let run = f.completed_run(&first).await;
    assert_eq!(
        (&run["input"], &run["tasks"][1]["output"], &run["total"]),
        (&json!(1), &json!(1), &json!(2)),
        "{run}"
    );
    assert_eq!(ids(&f.get("/api/runs").await), [first.as_str()]);

    let second = client.trigger(&Echo, 2).await.unwrap().run_id;
    f.completed_run(&second).await;
    let page = f.get("/api/runs?limit=1").await;
    assert_eq!(ids(&page), [second.as_str()]);
    assert_eq!(page["runs"][0]["status"], "completed");
    let cursor = page["nextCursor"].as_str().unwrap();
    let last = f.get(&format!("/api/runs?limit=1&cursor={cursor}")).await;
    assert_eq!(ids(&last), [first.as_str()]);

    // A server that starts now gets both runs from the stored events.
    let restarted = f.restart().await;
    assert_eq!(ids(&restarted.get("/api/runs").await), [second, first]);

    client.close().await.unwrap();
    worker.stop().await.unwrap();
    restarted.stop().await;
}

async fn next_message(socket: &mut WebSocketStream<MaybeTlsStream<TcpStream>>) -> Message {
    tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("a message arrives")
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_websocket_gets_the_new_run_events_of_its_project() {
    let f = Fixture::start(None).await;
    let trigger = |input: i64| json!({ "task": { "id": Echo::ID, "version": Echo::VERSION }, "input": input });
    let (_, old) = f
        .call("POST", "/api/runs", Some(&f.token), Some(trigger(1)))
        .await;

    let mut socket = f.websocket(&f.token).await;
    let (_, new) = f
        .call("POST", "/api/runs", Some(&f.token), Some(trigger(2)))
        .await;
    let Message::Text(queued) = next_message(&mut socket).await else {
        panic!("expected an event");
    };
    let queued: Value = serde_json::from_str(&queued).unwrap();
    assert!(queued["timestamp"].is_string(), "{queued}");
    assert_eq!(
        queued,
        json!({
            "runId": new["runId"], "type": "run_queued", "taskId": Echo::ID,
            "taskVersion": Echo::VERSION, "timestamp": queued["timestamp"]
        })
    );

    let worker = f.worker(|project| project.task(Echo, (), 1)).await;
    let mut events = Vec::new();
    while events.len() < 4 {
        if let Message::Text(text) = next_message(&mut socket).await {
            let event: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(event["node"]["taskId"], Echo::ID, "{event}");
            events.push((event["runId"].clone(), event["type"].clone()));
        }
    }
    for run in [&old, &new] {
        let types: Vec<&Value> = events
            .iter()
            .filter(|(run_id, _)| *run_id == run["runId"])
            .map(|(_, kind)| kind)
            .collect();
        assert_eq!(types, ["task_started", "task_finished"]);
    }

    worker.stop().await.unwrap();
    f.stop.cancel();
    let Message::Close(Some(frame)) = next_message(&mut socket).await else {
        panic!("expected a close frame");
    };
    assert_eq!(frame.code, CloseCode::Away);
    f.stop().await;
}

#[tokio::test]
async fn a_websocket_closes_when_its_token_expires() {
    let f = Fixture::start(None).await;
    let body = json!({ "project": f.project, "ttl": "2s" });
    let (status, minted) = f
        .call("POST", "/api/tokens", Some(&f.admin), Some(body))
        .await;
    assert_eq!(status, 200, "{minted}");
    let mut socket = f.websocket(minted["token"].as_str().unwrap()).await;
    let Message::Close(Some(frame)) = next_message(&mut socket).await else {
        panic!("expected a close frame");
    };
    assert_eq!(frame.code, CloseCode::Policy);

    let (status, _) = f.call("GET", "/ws", Some(&f.admin), None).await;
    assert_eq!(status, 403);
    let (status, _) = f.call("GET", "/ws", Some(&f.token), None).await;
    assert_eq!(status, 400, "not a WebSocket handshake");
    f.stop().await;
}
