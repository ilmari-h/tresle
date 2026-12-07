#![allow(dead_code)]

use async_nats::{
    HeaderMap,
    jetstream::{self, message::PublishMessage},
};
use async_trait::async_trait;
use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::{
    future::{Future, Ready, ready},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tresle_worker::{
    Client, Composable, ConnectionConfig, DynamicTask, ExecutionId, IdError, NatsResultsStore,
    Project, ProjectId, Registration, ResultKey, ResultsStore, ResultsStoreError, RunId,
    RunningWorker, StreamMode, TaskContext, TaskError, TaskId, TaskResult, Triggerable, Worker,
    WorkerConfig, Workflow, checkin, protocol,
};

/// A project with `registrations`, in the shape of the engine tests.
pub fn project(
    id: impl AsRef<str>,
    connection: ConnectionConfig,
    registrations: Vec<Registration>,
) -> Result<Project, IdError> {
    Ok(registrations
        .into_iter()
        .fold(Project::new(id, connection)?, Project::register))
}

pub trait WorkflowRegistration {
    fn registration(self) -> Registration;
}

impl<I, O> WorkflowRegistration for Workflow<I, O> {
    fn registration(self) -> Registration {
        self.into()
    }
}

pub const WAIT: Duration = Duration::from_secs(10);
const POLL: Duration = Duration::from_millis(50);

pub fn servers() -> String {
    std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into())
}

pub fn connection() -> ConnectionConfig {
    ConnectionConfig {
        servers: vec![servers()],
        stream_mode: Some(StreamMode::Create),
        ..Default::default()
    }
}

pub fn config() -> WorkerConfig {
    WorkerConfig::default()
}

/// Serializes the tests that use shared server state: streams, or the shared reaper consumer.
pub async fn serial() -> tokio::sync::MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::const_new(());
    LOCK.lock().await
}

/// Polls `check` until it returns `Some`, and panics after `WAIT`.
pub async fn eventually<T, F, Fut>(what: &str, mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        if let Some(value) = check().await {
            return value;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("timed out after {WAIT:?} waiting for {what}");
        }
        tokio::time::sleep(POLL).await;
    }
}

pub type Handler<I, O> =
    Box<dyn Fn(I, TaskContext) -> Ready<Result<O, TaskError>> + Send + Sync + 'static>;

/// A task handler that always succeeds with `run(input)`.
pub fn ok<I, O>(run: impl Fn(I) -> O + Send + Sync + 'static) -> Handler<I, O> {
    Box::new(move |input, _| ready(Ok(run(input))))
}

/// Like [`ok`], and counts each call in `calls`.
pub fn counted<I, O>(
    calls: &Counter,
    run: impl Fn(I) -> O + Send + Sync + 'static,
) -> Handler<I, O> {
    let calls = calls.clone();
    Box::new(move |input, _| {
        calls.hit();
        ready(Ok(run(input)))
    })
}

/// One test's view of NATS. All ids get a unique suffix, so tests can share one server.
pub struct World {
    suffix: String,
    pub project: ProjectId,
    pub client: Client,
    pub nats: async_nats::Client,
    pub js: jetstream::Context,
    workers: Mutex<Vec<RunningWorker>>,
    servers: CancellationToken,
    served: std::sync::Mutex<HashSet<ProjectId>>,
}

impl Drop for World {
    fn drop(&mut self) {
        self.servers.cancel();
    }
}

impl World {
    pub async fn new() -> Self {
        let suffix = nanoid::nanoid!(10, &nanoid::alphabet::SAFE[2..]).to_lowercase();
        let project = ProjectId::try_from(format!("project-{suffix}")).unwrap();
        let client = Client::connect(project.clone(), connection())
            .await
            .expect("connect the client");
        let nats = async_nats::connect(servers())
            .await
            .expect("connect to NATS");
        Self {
            suffix,
            project: project.clone(),
            client,
            js: jetstream::new(nats.clone()),
            nats,
            workers: Mutex::default(),
            servers: CancellationToken::new(),
            served: Default::default(),
        }
    }

    /// Answers the check-ins of `project` like the tresle server, with `store` or the NATS store.
    pub async fn serve(&self, project: &ProjectId, store: Option<Arc<dyn ResultsStore>>) {
        assert!(
            self.served.lock().unwrap().insert(project.clone()),
            "{project} already has a check-in responder"
        );
        let store = store.unwrap_or_else(|| Arc::new(NatsResultsStore::new(self.js.clone())));
        let responder =
            checkin::CheckinResponder::subscribe(self.nats.clone(), project.clone(), store)
                .await
                .expect("subscribe to check-ins");
        tokio::spawn(responder.run(self.servers.child_token()));
    }

    pub fn id(&self, name: &str) -> String {
        format!("{name}-{}", self.suffix)
    }

    pub fn task<I, O, F, Fut>(&self, name: &str, run: F) -> DynamicTask<I, O>
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(I, TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
    {
        self.task_version(name, 1, run)
    }

    pub fn task_version<I, O, F, Fut>(&self, name: &str, version: u32, run: F) -> DynamicTask<I, O>
    where
        I: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(I, TaskContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, TaskError>> + Send + 'static,
    {
        DynamicTask::new(self.id(name), version, run).unwrap()
    }

    pub fn workflow<I, O>(&self, name: &str, first: impl Composable<I, O>) -> Workflow<I, O> {
        Workflow::new(self.id(name), first).unwrap()
    }

    pub async fn worker(
        &self,
        registrations: impl IntoIterator<Item = Registration>,
    ) -> RunningWorker {
        self.worker_with(|_| {}, registrations).await
    }

    pub async fn worker_with(
        &self,
        configure: impl FnOnce(&mut WorkerConfig),
        registrations: impl IntoIterator<Item = Registration>,
    ) -> RunningWorker {
        let mut config = config();
        configure(&mut config);
        let project = project(
            &self.project,
            connection(),
            registrations.into_iter().collect(),
        )
        .unwrap();
        self.worker_for(config, vec![project]).await
    }

    pub async fn worker_for(&self, config: WorkerConfig, projects: Vec<Project>) -> RunningWorker {
        for project in &projects {
            if !self.served.lock().unwrap().contains(project.id()) {
                self.serve(project.id(), None).await;
            }
        }
        let worker = Worker::new(config, projects)
            .start()
            .await
            .expect("start the worker");
        self.workers.lock().await.push(worker.clone());
        worker
    }

    /// The registry entry of `workflow`, if a worker registered it.
    pub async fn registered<I, O>(&self, workflow: &Workflow<I, O>) -> Option<Value> {
        let subject = protocol::workflow_subject(&self.project, workflow.id(), &workflow.version());
        let message = self
            .js
            .get_stream(protocol::WORKFLOWS_STREAM)
            .await
            .unwrap()
            .get_last_raw_message_by_subject(&subject)
            .await
            .ok()?;
        Some(serde_json::from_slice(&message.payload).unwrap())
    }

    pub async fn stop_all(&self) {
        for worker in self.workers.lock().await.drain(..) {
            worker.stop().await.expect("stop the worker");
        }
    }

    pub async fn trigger<I: Serialize>(&self, target: &impl Triggerable<I>, input: I) -> Run {
        let result = self.client.trigger(target, input).await.expect("trigger");
        self.run(&result.run_id)
    }

    /// Returns the run and whether this trigger enqueued it.
    pub async fn trigger_enqueued<I: Serialize>(
        &self,
        target: &impl Triggerable<I>,
        input: I,
    ) -> (Run, bool) {
        let result = self.client.trigger(target, input).await.expect("trigger");
        (self.run(&result.run_id), result.enqueued)
    }

    pub fn run(&self, run_id: &str) -> Run {
        Run {
            project: self.project.clone(),
            id: RunId::try_from(run_id).unwrap(),
            js: self.js.clone(),
        }
    }

    pub async fn publish(&self, subject: String, headers: HeaderMap, body: &Value, msg_id: &str) {
        let payload = if body.is_null() {
            Bytes::new()
        } else {
            Bytes::from(serde_json::to_vec(body).unwrap())
        };
        let message = PublishMessage::build()
            .payload(payload)
            .headers(headers)
            .message_id(msg_id);
        self.js
            .send_publish(subject, message)
            .await
            .unwrap()
            .await
            .expect("publish");
    }

    /// Messages that wait for delivery or for an ack on `consumer` of `stream`.
    pub async fn pending(&self, stream: &str, consumer: &str) -> u64 {
        let info = self
            .js
            .get_stream(stream)
            .await
            .unwrap()
            .consumer_info(consumer)
            .await
            .expect("the consumer exists");
        info.num_pending + info.num_ack_pending as u64
    }

    pub async fn assert_idle(&self, task: &TaskId, version: u32) {
        let consumer = protocol::task_consumer(&self.project, task, version);
        eventually(&format!("an idle {consumer}"), || async {
            let pending = self.pending(protocol::TASKS_STREAM, &consumer).await;
            (pending == 0).then_some(())
        })
        .await;
    }

    /// Pulls and naks the next message of `task` `times` times. One more pull makes the server
    /// send the max-deliveries advisory.
    pub async fn exhaust(&self, task: &TaskId, version: u32, times: usize) {
        use futures_util::StreamExt;
        let consumer = self
            .js
            .get_stream(protocol::TASKS_STREAM)
            .await
            .unwrap()
            .get_consumer::<jetstream::consumer::pull::Config>(&protocol::task_consumer(
                &self.project,
                task,
                version,
            ))
            .await
            .unwrap();
        for _ in 0..times {
            let message = consumer
                .fetch()
                .max_messages(1)
                .expires(Duration::from_secs(3))
                .messages()
                .await
                .unwrap()
                .next()
                .await
                .expect("a message to nak")
                .unwrap();
            message
                .ack_with(jetstream::AckKind::Nak(None))
                .await
                .unwrap();
        }
        let extra = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(1))
            .messages()
            .await
            .unwrap()
            .next()
            .await;
        assert!(
            extra.is_none(),
            "the message was delivered after its last attempt"
        );
    }
}

/// The stored records of one run.
#[derive(Clone)]
pub struct Run {
    pub project: ProjectId,
    pub id: RunId,
    js: jetstream::Context,
}

impl Run {
    pub async fn read(&self, stream: &str, subject: &str) -> Option<Value> {
        let message = self
            .js
            .get_stream(stream)
            .await
            .unwrap()
            .get_last_raw_message_by_subject(subject)
            .await
            .ok()?;
        if message.payload.is_empty() {
            return Some(Value::Null);
        }
        Some(serde_json::from_slice(&message.payload).unwrap())
    }

    async fn wait(&self, stream: &str, subject: String) -> Value {
        eventually(&subject, || self.read(stream, &subject)).await
    }

    fn result_subject(&self, step: u32) -> String {
        protocol::result_subject(&self.project, &self.id, &ExecutionId::for_step(step))
    }

    /// The stored `TaskResult` of `step`, as JSON.
    pub async fn result(&self, step: u32) -> Value {
        self.wait(protocol::RESULTS_STREAM, self.result_subject(step))
            .await
    }

    pub async fn output<T: DeserializeOwned>(&self, step: u32) -> T {
        let result = self.result(step).await;
        assert_eq!(result["status"], "completed", "step {step}: {result}");
        serde_json::from_value(result["output"].clone()).unwrap()
    }

    /// The `error` of a failed `step`.
    pub async fn error(&self, step: u32) -> Value {
        let result = self.result(step).await;
        assert_eq!(result["status"], "failed", "step {step}: {result}");
        result["error"].clone()
    }

    pub async fn receipt(&self, step: u32) -> Value {
        let subject =
            protocol::history_subject(&self.project, &self.id, &ExecutionId::for_step(step));
        self.wait(protocol::HISTORY_STREAM, subject).await
    }

    /// `name` is the event id after the `<run_id>:` prefix, for example `0:1:task_started`.
    pub async fn event(&self, name: &str) -> Value {
        let subject =
            protocol::event_subject(&self.project, &self.id, &format!("{}:{name}", self.id));
        self.wait(protocol::HISTORY_STREAM, subject).await
    }

    pub async fn assert_no_result(&self, step: u32, wait: Duration) {
        tokio::time::sleep(wait).await;
        let result = self
            .read(protocol::RESULTS_STREAM, &self.result_subject(step))
            .await;
        assert!(result.is_none(), "step {step} has a result: {result:?}");
    }
}

#[derive(Clone, Default)]
pub struct Counter(Arc<AtomicU32>);

impl Counter {
    /// Returns the count after this hit.
    pub fn hit(&self) -> u32 {
        self.0.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn get(&self) -> u32 {
        self.0.load(Ordering::SeqCst)
    }
}

/// Tracks how many callers are inside at once, and the highest such count.
#[derive(Clone, Default)]
pub struct Gauge {
    running: Arc<AtomicU32>,
    max: Arc<AtomicU32>,
}

impl Gauge {
    pub fn enter(&self) -> GaugeGuard {
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(running, Ordering::SeqCst);
        GaugeGuard(self.running.clone())
    }

    pub fn max(&self) -> u32 {
        self.max.load(Ordering::SeqCst)
    }
}

pub struct GaugeGuard(Arc<AtomicU32>);

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
pub struct MemoryResultsStore {
    pub results: Mutex<HashMap<ResultKey, TaskResult>>,
}

impl MemoryResultsStore {
    pub async fn wait(&self, project: &ProjectId, run_id: &RunId, step: u32) -> TaskResult {
        let key = ResultKey::new(project.clone(), run_id.clone(), ExecutionId::for_step(step));
        eventually("a result in the memory store", || async {
            self.results.lock().await.get(&key).cloned()
        })
        .await
    }
}

#[async_trait]
impl ResultsStore for MemoryResultsStore {
    async fn get(&self, key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError> {
        Ok(self.results.lock().await.get(key).cloned())
    }

    async fn put_if_absent(
        &self,
        key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError> {
        let mut results = self.results.lock().await;
        Ok(results.entry(key.clone()).or_insert(result).clone())
    }

    async fn delete(&self, key: &ResultKey) -> Result<(), ResultsStoreError> {
        self.results.lock().await.remove(key);
        Ok(())
    }
}
