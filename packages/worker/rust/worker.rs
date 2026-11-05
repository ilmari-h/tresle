use crate::{
    config::{AuthConfig, StreamMode, WorkerConfig},
    error::{ErrorInfo, TaskError, WorkerError},
    model::TaskContext,
    protocol::{
        self, ADVISORIES_STREAM, HISTORY_STREAM, REAPER_CONSUMER, RunTaskNode, StepHeaders,
        TASKS_STREAM,
    },
    task::{Registration, RegistrationItem, WorkflowStep},
};
use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, PullConsumer, pull},
    message::PublishMessage,
    stream::{Config as StreamConfig, RetentionPolicy, StorageType},
};
use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{sync::Mutex, task::JoinHandle};
use tokio_util::sync::CancellationToken;

const PULL_EXPIRES: Duration = Duration::from_secs(2);
const REAPER_MAX_DELIVER: i64 = 20;
const REAPER_RETRY_DELAY: Duration = Duration::from_secs(5);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LogRecord {
    pub level: &'static str,
    pub message: String,
}

pub(crate) type LogSink = Arc<dyn Fn(LogRecord) + Send + Sync>;

fn tracing_sink() -> LogSink {
    Arc::new(|record| match record.level {
        "warn" => tracing::warn!("{}", record.message),
        "error" => tracing::error!("{}", record.message),
        _ => tracing::info!("{}", record.message),
    })
}

pub struct Worker {
    config: WorkerConfig,
    registrations: Vec<Registration>,
    log: LogSink,
}

impl Worker {
    pub fn new(config: WorkerConfig, registrations: Vec<Registration>) -> Self {
        Self {
            config,
            registrations,
            log: tracing_sink(),
        }
    }

    #[cfg(feature = "napi")]
    pub(crate) fn from_parts(
        config: WorkerConfig,
        registrations: Vec<Registration>,
        log: LogSink,
    ) -> Self {
        Self {
            config,
            registrations,
            log,
        }
    }

    pub async fn start(self) -> Result<RunningWorker, WorkerError> {
        self.config.validate().map_err(WorkerError::Config)?;
        validate_registrations(&self.registrations)?;
        let mut task_registrations = Vec::new();
        let mut workflows = HashMap::new();
        for registration in self.registrations {
            match registration.item {
                RegistrationItem::Task { task, concurrency } => {
                    task_registrations.push((task, concurrency));
                }
                RegistrationItem::Workflow { id, steps } => {
                    workflows.insert(id, steps);
                }
            }
        }
        let client = connect(&self.config).await?;
        let context = jetstream::new(client.clone());
        if let Err(error) = ensure_streams(&context, self.config.stream_mode()).await {
            let _ = client.drain().await;
            return Err(error);
        }

        let engine = Arc::new(Engine {
            client: client.clone(),
            context,
            config: self.config,
            workflows,
            stop: CancellationToken::new(),
            log: self.log,
        });
        let mut loops = Vec::new();
        setup_reaper(&engine, &mut loops).await?;

        let mut summary = engine
            .workflows
            .keys()
            .map(|id| format!("workflow:{id}"))
            .collect::<Vec<_>>();
        summary.sort();
        for (task, concurrency) in task_registrations {
            let name = protocol::task_consumer(&task.id);
            let consumer = upsert_consumer(
                &engine,
                TASKS_STREAM,
                &name,
                Some(protocol::task_subject(&task.id)),
                task.retry.max_attempts as i64,
            )
            .await?;
            summary.push(format!("task:{} x{concurrency}", task.id));
            for _ in 0..concurrency {
                let engine = engine.clone();
                let task = task.clone();
                let consumer = consumer.clone();
                let name = name.clone();
                loops.push(tokio::spawn(async move {
                    pull_loop(engine, name, consumer, move |engine, message| {
                        let task = task.clone();
                        async move { execute_task(engine, task, message).await }
                    })
                    .await;
                }));
            }
        }

        engine.info(format!("tresle worker started: {}", summary.join(", ")));
        Ok(RunningWorker {
            inner: Arc::new(RunningWorkerInner {
                engine,
                loops: Mutex::new(Some(loops)),
            }),
        })
    }
}

#[derive(Clone)]
pub struct RunningWorker {
    inner: Arc<RunningWorkerInner>,
}

struct RunningWorkerInner {
    engine: Arc<Engine>,
    loops: Mutex<Option<Vec<JoinHandle<()>>>>,
}

impl RunningWorker {
    pub async fn stop(&self) -> Result<(), WorkerError> {
        self.inner.engine.stop.cancel();
        if let Some(loops) = self.inner.loops.lock().await.take() {
            for result in futures_util::future::join_all(loops).await {
                if let Err(error) = result {
                    self.inner
                        .engine
                        .error(format!("worker loop failed: {error}"));
                }
            }
            self.inner
                .engine
                .client
                .drain()
                .await
                .map_err(WorkerError::nats)?;
        }
        Ok(())
    }
}

struct Engine {
    client: async_nats::Client,
    context: jetstream::Context,
    config: WorkerConfig,
    workflows: HashMap<String, Vec<WorkflowStep>>,
    stop: CancellationToken,
    log: LogSink,
}

impl Engine {
    fn log(&self, level: &'static str, message: String) {
        (self.log)(LogRecord { level, message });
    }
    fn info(&self, message: String) {
        self.log("info", message);
    }
    fn warn(&self, message: String) {
        self.log("warn", message);
    }
    fn error(&self, message: String) {
        self.log("error", message);
    }
}

fn validate_registrations(registrations: &[Registration]) -> Result<(), WorkerError> {
    if registrations.is_empty() {
        return Err(WorkerError::Registration(
            "provide at least one task or workflow".into(),
        ));
    }
    let mut seen = HashMap::<String, &'static str>::new();
    for registration in registrations {
        let (kind, id) = match &registration.item {
            RegistrationItem::Task { task, concurrency } => {
                if *concurrency == 0 {
                    return Err(WorkerError::Registration(
                        "concurrency must be an integer >= 1, got 0".into(),
                    ));
                }
                if task.retry.max_attempts == 0 {
                    return Err(WorkerError::Registration(format!(
                        "task \"{}\": retry.maxAttempts must be at least 1",
                        task.id
                    )));
                }
                ("task", task.id.as_str())
            }
            RegistrationItem::Workflow { id, steps } => {
                if steps.is_empty() {
                    return Err(WorkerError::Registration(format!(
                        "workflow \"{id}\" has no tasks"
                    )));
                }
                ("workflow", id.as_str())
            }
        };
        protocol::assert_valid_id(kind, id)?;
        let key = format!("{kind}:{id}");
        if seen.insert(key, kind).is_some() {
            return Err(WorkerError::Registration(format!(
                "duplicate {kind} id \"{id}\""
            )));
        }
    }
    Ok(())
}

pub(crate) async fn connect(config: &WorkerConfig) -> Result<async_nats::Client, WorkerError> {
    let mut options = async_nats::ConnectOptions::new();
    if let Some(name) = &config.name {
        options = options.name(name);
    }
    if let Some(auth) = &config.auth {
        options = match auth {
            AuthConfig::Token { token } => options.token(token.clone()),
            AuthConfig::Userpass { username, password } => {
                options.user_and_password(username.clone(), password.clone())
            }
            AuthConfig::Credentials { path } => options
                .credentials_file(path)
                .await
                .map_err(WorkerError::nats)?,
        };
    }
    if let Some(tls) = &config.tls {
        options = options.require_tls(true);
        if let Some(ca) = &tls.ca_file {
            options = options.add_root_certificates(ca.clone());
        }
        if let (Some(cert), Some(key)) = (&tls.cert_file, &tls.key_file) {
            options = options.add_client_certificate(cert.clone(), key.clone());
        }
    }
    options
        .connect(config.servers.clone())
        .await
        .map_err(WorkerError::nats)
}

pub(crate) async fn ensure_streams(
    context: &jetstream::Context,
    mode: StreamMode,
) -> Result<(), WorkerError> {
    let configs = [
        StreamConfig {
            name: TASKS_STREAM.into(),
            subjects: vec!["tresle.task.>".into()],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,
            duplicate_window: DAY,
            ..Default::default()
        },
        StreamConfig {
            name: HISTORY_STREAM.into(),
            subjects: vec!["tresle.history.>".into()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            max_age: DAY * 7,
            duplicate_window: DAY,
            ..Default::default()
        },
        StreamConfig {
            name: ADVISORIES_STREAM.into(),
            subjects: vec![format!(
                "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{TASKS_STREAM}.*"
            )],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,
            max_age: DAY * 7,
            ..Default::default()
        },
    ];
    for config in configs {
        let stream = match context.get_stream(&config.name).await {
            Ok(stream) => stream,
            Err(_error) if matches!(mode, StreamMode::Create) => context
                .create_stream(config.clone())
                .await
                .map_err(WorkerError::nats)?,
            Err(_) => {
                return Err(WorkerError::Config(format!(
                    "stream {} does not exist. Create it on the NATS server before you start tresle. To create it automatically in local development, set NODE_ENV=development.",
                    config.name
                )));
            }
        };
        let existing = &stream.cached_info().config;
        let missing = config
            .subjects
            .iter()
            .any(|subject| !existing.subjects.contains(subject));
        if existing.retention != config.retention || missing {
            return Err(WorkerError::Config(format!(
                "stream {} is not compatible with tresle",
                config.name
            )));
        }
    }
    Ok(())
}

async fn upsert_consumer(
    engine: &Engine,
    stream_name: &str,
    name: &str,
    filter_subject: Option<String>,
    max_deliver: i64,
) -> Result<PullConsumer, WorkerError> {
    let stream = engine
        .context
        .get_stream(stream_name)
        .await
        .map_err(WorkerError::nats)?;
    let config = pull::Config {
        durable_name: Some(name.into()),
        name: Some(name.into()),
        ack_policy: AckPolicy::Explicit,
        ack_wait: Duration::from_millis(engine.config.ack_wait_ms),
        max_deliver,
        filter_subject: filter_subject.unwrap_or_default(),
        ..Default::default()
    };
    if stream.consumer_info(name).await.is_ok() {
        stream
            .update_consumer(config)
            .await
            .map_err(WorkerError::nats)
    } else {
        stream
            .create_consumer(config)
            .await
            .map_err(WorkerError::nats)
    }
}

async fn setup_reaper(
    engine: &Arc<Engine>,
    loops: &mut Vec<JoinHandle<()>>,
) -> Result<(), WorkerError> {
    let consumer = upsert_consumer(
        engine,
        ADVISORIES_STREAM,
        REAPER_CONSUMER,
        None,
        REAPER_MAX_DELIVER,
    )
    .await?;
    let engine = engine.clone();
    loops.push(tokio::spawn(async move {
        pull_loop(
            engine,
            REAPER_CONSUMER.into(),
            consumer,
            |engine, message| async move { reap(engine, message).await },
        )
        .await;
    }));
    Ok(())
}

async fn pull_loop<F, Fut>(engine: Arc<Engine>, name: String, consumer: PullConsumer, handle: F)
where
    F: Fn(Arc<Engine>, jetstream::Message) -> Fut + Send + Sync + 'static,
    Fut: FutureResult,
{
    let mut failures = 0u32;
    while !engine.stop.is_cancelled() {
        let result = async {
            let mut messages = consumer
                .fetch()
                .max_messages(1)
                .expires(PULL_EXPIRES)
                .messages()
                .await
                .map_err(WorkerError::nats)?;
            match messages.next().await {
                Some(Ok(message)) => Ok(Some(message)),
                Some(Err(error)) => Err(WorkerError::nats(error)),
                None => Ok(None),
            }
        }
        .await;
        let message = match result {
            Ok(message) => {
                failures = 0;
                message
            }
            Err(error) => {
                if engine.stop.is_cancelled() {
                    return;
                }
                failures += 1;
                let delay = engine.config.pull_backoff.delay(failures);
                engine.warn(format!(
                    "pull from {name} failed ({failures} in a row), retrying in {}ms: {error}",
                    delay.as_millis()
                ));
                tokio::select! { _ = engine.stop.cancelled() => return, _ = tokio::time::sleep(delay) => {} }
                continue;
            }
        };
        let Some(message) = message else {
            continue;
        };
        let subject = message.subject.to_string();
        let sequence = message
            .info()
            .map(|info| info.stream_sequence)
            .unwrap_or_default();
        if let Err(error) = handle(engine.clone(), message).await_result().await {
            engine.error(format!(
                "handler for {subject} seq {sequence} threw: {error}"
            ));
        }
    }
}

trait FutureResult: std::future::Future<Output = Result<(), WorkerError>> + Send + 'static {
    fn await_result(self) -> Self
    where
        Self: Sized,
    {
        self
    }
}
impl<T> FutureResult for T where
    T: std::future::Future<Output = Result<(), WorkerError>> + Send + 'static
{
}

#[derive(Deserialize)]
struct TaskMessage {
    input: Value,
}

async fn execute_task(
    engine: Arc<Engine>,
    task: crate::task::ErasedTask,
    message: jetstream::Message,
) -> Result<(), WorkerError> {
    let mut headers = match StepHeaders::read(message.headers.as_ref()) {
        Ok(headers) => headers,
        Err(error) => {
            engine.error(format!("dropping message {}: {error}", message.subject));
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
    };
    if headers.workflow_start {
        let invalid = if headers.workflow_id.is_none() {
            Some("a workflow start has no workflow id".to_string())
        } else if headers.step != 0 {
            Some("a workflow start must use step 0".to_string())
        } else if !headers.next.is_empty() {
            Some("a workflow start cannot contain a client-defined task plan".to_string())
        } else if headers.node.as_ref().map(|node| node.task_id.as_str()) != Some(task.id.as_str())
        {
            Some(format!(
                "workflow start metadata does not match task \"{}\"",
                task.id
            ))
        } else {
            None
        };
        if let Some(error) = invalid {
            engine.error(format!("dropping message {}: {error}", message.subject));
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }

        let workflow_id = headers.workflow_id.as_ref().expect("validated above");
        let Some(steps) = engine.workflows.get(workflow_id) else {
            engine.warn(format!(
                "worker cannot expand workflow \"{workflow_id}\" for task \"{}\"; requeuing",
                task.id
            ));
            message
                .ack_with(AckKind::Nak(Some(Duration::from_secs(1))))
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        };
        let Some(first) = steps.first() else {
            return Err(WorkerError::Registration(format!(
                "workflow \"{workflow_id}\" has no tasks"
            )));
        };
        if first.task_id != task.id {
            engine.error(format!(
                "dropping workflow \"{workflow_id}\" start: task \"{}\" is not its first task",
                task.id
            ));
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
        let nodes = steps
            .iter()
            .enumerate()
            .map(|(step, item)| RunTaskNode {
                node_id: format!("{}:{step}", headers.run_id),
                step: step as u32,
                task_id: item.task_id.clone(),
                parent_workflow_id: item.workflow_path.last().cloned(),
                workflow_path: item.workflow_path.clone(),
                parent_node_id: (step > 0).then(|| format!("{}:{}", headers.run_id, step - 1)),
            })
            .collect::<Vec<_>>();
        headers.node = nodes.first().cloned();
        headers.next = nodes.into_iter().skip(1).collect();
    }
    let attempt = message.info().map_err(WorkerError::nats)?.delivered as u32;
    let prefix = format!(
        "[{} {}#{} attempt {}]",
        task.id, headers.run_id, headers.step, attempt
    );
    let body: TaskMessage =
        serde_json::from_slice(&message.payload).map_err(WorkerError::protocol)?;
    if headers.workflow_start
        && let Some(workflow_id) = &headers.workflow_id
    {
        append_event(
            &engine,
            json!({
                "eventId": format!("{}:{workflow_id}:workflow_started", headers.run_id),
                "type": "workflow_started",
                "runId": headers.run_id,
                "workflowId": workflow_id,
                "workflowPath": [workflow_id],
                "input": body.input,
                "at": now()
            }),
        )
        .await?;
        if attempt == 1 {
            engine.info(format!(
                "[workflow {workflow_id} {}] started",
                headers.run_id
            ));
        }
    }
    if let Some(existing) =
        read_history(&engine, &headers.run_id, &headers.step.to_string()).await?
    {
        engine.info(format!(
            "{prefix} already {}, skipping",
            existing["status"].as_str().unwrap_or("recorded")
        ));
        if existing["status"] == "completed" {
            enqueue_next(&engine, &headers, existing["output"].clone()).await?;
        }
        message.double_ack().await.map_err(WorkerError::nats)?;
        return Ok(());
    }

    append_task_event(
        &engine,
        &headers,
        attempt,
        "task_started",
        Some(body.input.clone()),
    )
    .await?;
    let task_cancel = engine.stop.child_token();
    let heartbeat_done = CancellationToken::new();
    let heartbeat = tokio::spawn(run_heartbeat(
        message.clone(),
        Duration::from_millis(engine.config.ack_wait_ms / 3),
        heartbeat_done.clone(),
    ));
    let context = TaskContext {
        task_id: task.id.clone(),
        run_id: headers.run_id.clone(),
        workflow_id: headers.workflow_id.clone(),
        step: headers.step,
        attempt,
        cancellation: task_cancel.clone(),
    };
    let work = (task.handler)(body.input, context);
    let result = if let Some(timeout_ms) = task.timeout_ms {
        tokio::select! {
            result = work => result,
            _ = tokio::time::sleep(Duration::from_millis(timeout_ms)) => {
                task_cancel.cancel();
                Err(TaskError::named("TimeoutError", "The operation timed out", false))
            }
        }
    } else {
        work.await
    };
    heartbeat_done.cancel();
    let _ = heartbeat.await;

    match result {
        Ok(output) => {
            let node = headers.node.clone();
            let record = json!({ "status": "completed", "output": output, "attempt": attempt, "at": now(), "node": node });
            let stored =
                write_history_once(&engine, &headers.run_id, &headers.step.to_string(), record)
                    .await?;
            if stored["status"] == "completed" {
                enqueue_next(&engine, &headers, stored["output"].clone()).await?;
            }
            message.double_ack().await.map_err(WorkerError::nats)?;
        }
        Err(error) => {
            if !error.non_retryable && attempt < task.retry.max_attempts {
                let delay = Duration::from_millis(task.retry.delay_ms(attempt));
                engine.warn(format!(
                    "{prefix} failed, retrying in {}ms: {error}",
                    delay.as_millis()
                ));
                append_task_event(&engine, &headers, attempt, "task_retrying", None).await?;
                message
                    .ack_with(AckKind::Nak(Some(delay)))
                    .await
                    .map_err(WorkerError::nats)?;
            } else {
                engine.error(format!("{prefix} failed: {error}"));
                let node = headers.node.clone();
                let record = json!({ "status": "failed", "error": error.info, "attempt": attempt, "at": now(), "node": node });
                let stored =
                    write_history_once(&engine, &headers.run_id, &headers.step.to_string(), record)
                        .await?;
                if stored["status"] == "completed" {
                    enqueue_next(&engine, &headers, stored["output"].clone()).await?;
                    message.double_ack().await.map_err(WorkerError::nats)?;
                } else {
                    if let Some(workflow_id) = &headers.workflow_id {
                        append_workflow_terminal(
                            &engine,
                            &headers.run_id,
                            workflow_id,
                            "workflow_failed",
                            headers.node.as_ref().map(|node| node.node_id.as_str()),
                        )
                        .await?;
                    }
                    message
                        .ack_with(AckKind::Term)
                        .await
                        .map_err(WorkerError::nats)?;
                }
            }
        }
    }
    Ok(())
}

async fn run_heartbeat(message: jetstream::Message, interval: Duration, done: CancellationToken) {
    let mut ticker = tokio::time::interval(interval.max(Duration::from_millis(1)));
    ticker.tick().await;
    loop {
        tokio::select! {
            _ = done.cancelled() => return,
            _ = ticker.tick() => { if message.ack_with(AckKind::Progress).await.is_err() { return; } }
        }
    }
}

async fn enqueue_next(
    engine: &Engine,
    headers: &StepHeaders,
    output: Value,
) -> Result<(), WorkerError> {
    let Some((next, rest)) = headers.next.split_first() else {
        if let Some(workflow_id) = &headers.workflow_id {
            append_workflow_terminal(
                engine,
                &headers.run_id,
                workflow_id,
                "workflow_completed",
                None,
            )
            .await?;
        }
        return Ok(());
    };
    publish_task(
        engine,
        &next.task_id,
        output,
        StepHeaders {
            run_id: headers.run_id.clone(),
            step: next.step,
            workflow_id: headers.workflow_id.clone(),
            workflow_start: false,
            node: Some(next.clone()),
            next: rest.to_vec(),
        },
    )
    .await
}

async fn publish_task(
    engine: &Engine,
    task_id: &str,
    input: Value,
    headers: StepHeaders,
) -> Result<(), WorkerError> {
    let payload =
        Bytes::from(serde_json::to_vec(&json!({ "input": input })).map_err(WorkerError::protocol)?);
    let publish = PublishMessage::build()
        .payload(payload)
        .headers(headers.to_headers()?)
        .message_id(format!("{}:{}", headers.run_id, headers.step));
    engine
        .context
        .send_publish(protocol::task_subject(task_id), publish)
        .await
        .map_err(WorkerError::nats)?
        .await
        .map_err(WorkerError::nats)?;
    Ok(())
}

async fn read_history(
    engine: &Engine,
    run_id: &str,
    key: &str,
) -> Result<Option<Value>, WorkerError> {
    let stream = engine
        .context
        .get_stream(HISTORY_STREAM)
        .await
        .map_err(WorkerError::nats)?;
    match stream
        .get_last_raw_message_by_subject(&protocol::history_subject(run_id, key))
        .await
    {
        Ok(message) => serde_json::from_slice(&message.payload)
            .map(Some)
            .map_err(WorkerError::protocol),
        Err(_) => Ok(None),
    }
}

async fn write_history_once(
    engine: &Engine,
    run_id: &str,
    key: &str,
    record: Value,
) -> Result<Value, WorkerError> {
    let subject = protocol::history_subject(run_id, key);
    let payload = Bytes::from(serde_json::to_vec(&record).map_err(WorkerError::protocol)?);
    let publish = PublishMessage::build()
        .payload(payload)
        .expected_last_subject_sequence(0);
    if let Ok(ack) = engine.context.send_publish(subject, publish).await {
        if ack.await.is_ok() {
            return Ok(record);
        }
    }
    read_history(engine, run_id, key)
        .await?
        .ok_or_else(|| WorkerError::protocol("history write failed and no winning record exists"))
}

async fn append_event(engine: &Engine, event: Value) -> Result<(), WorkerError> {
    let run_id = event["runId"]
        .as_str()
        .ok_or_else(|| WorkerError::protocol("event has no runId"))?;
    let event_id = event["eventId"]
        .as_str()
        .ok_or_else(|| WorkerError::protocol("event has no eventId"))?;
    let subject = protocol::event_subject(run_id, event_id);
    let payload = Bytes::from(serde_json::to_vec(&event).map_err(WorkerError::protocol)?);
    let publish = PublishMessage::build()
        .payload(payload)
        .expected_last_subject_sequence(0);
    if let Ok(ack) = engine.context.send_publish(subject, publish).await {
        let _ = ack.await;
    }
    Ok(())
}

async fn append_task_event(
    engine: &Engine,
    headers: &StepHeaders,
    attempt: u32,
    kind: &str,
    input: Option<Value>,
) -> Result<(), WorkerError> {
    let Some(node) = &headers.node else {
        return Ok(());
    };
    let mut event = json!({
        "eventId": format!("{}:{}:{}", node.node_id, attempt, kind), "type": kind,
        "runId": headers.run_id, "node": node, "attempt": attempt, "at": now()
    });
    if let Some(input) = input {
        event["input"] = input;
    }
    append_event(engine, event).await
}

async fn append_workflow_terminal(
    engine: &Engine,
    run_id: &str,
    workflow_id: &str,
    kind: &str,
    failed_node_id: Option<&str>,
) -> Result<(), WorkerError> {
    let mut event = json!({
        "eventId": format!("{run_id}:{workflow_id}:{kind}"), "type": kind,
        "runId": run_id, "workflowId": workflow_id, "at": now()
    });
    if let Some(node_id) = failed_node_id {
        event["failedNodeId"] = json!(node_id);
    }
    append_event(engine, event).await
}

#[derive(Deserialize)]
struct Advisory {
    stream_seq: u64,
    deliveries: u32,
}

async fn reap(engine: Arc<Engine>, message: jetstream::Message) -> Result<(), WorkerError> {
    let result: Result<(), WorkerError> = async {
        let advisory: Advisory = serde_json::from_slice(&message.payload).map_err(WorkerError::protocol)?;
        let stream = engine.context.get_stream(TASKS_STREAM).await.map_err(WorkerError::nats)?;
        if let Ok(stored) = stream.get_raw_message(advisory.stream_seq).await {
            let headers = StepHeaders::read(Some(&stored.headers))?;
            let key = headers.step.to_string();
            let record = json!({
                "status": "failed", "error": ErrorInfo { name: "MaxDeliveriesExceeded".into(), message: format!("no result after {} deliveries", advisory.deliveries) },
                "attempt": advisory.deliveries, "at": now(), "node": headers.node
            });
            let _ = write_history_once(&engine, &headers.run_id, &key, record).await?;
            if let Some(workflow_id) = &headers.workflow_id { append_workflow_terminal(&engine, &headers.run_id, workflow_id, "workflow_failed", headers.node.as_ref().map(|node| node.node_id.as_str())).await?; }
            stream.delete_message(advisory.stream_seq).await.map_err(WorkerError::nats)?;
        }
        message.double_ack().await.map_err(WorkerError::nats)?;
        Ok(())
    }.await;
    if let Err(error) = result {
        engine.error(format!(
            "reaper: could not handle advisory, retrying: {error}"
        ));
        message
            .ack_with(AckKind::Nak(Some(REAPER_RETRY_DELAY)))
            .await
            .map_err(WorkerError::nats)?;
    }
    Ok(())
}

fn now() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| chrono_free_iso(duration.as_secs()))
        .unwrap_or_else(|_| "1970-01-01T00:00:00.000Z".into())
}

fn chrono_free_iso(seconds: u64) -> String {
    // RFC 3339 dates are part of the public record. This small conversion avoids a full date dependency.
    const DAYS_TO_1970: i64 = 719_468;
    let days = (seconds / 86_400) as i64;
    let z = days + DAYS_TO_1970;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    let day_seconds = seconds % 86_400;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.000Z",
        day_seconds / 3_600,
        day_seconds % 3_600 / 60,
        day_seconds % 60
    )
}

#[cfg(feature = "napi")]
pub(crate) fn raw_task(
    id: String,
    retry: crate::model::RetryPolicy,
    timeout_ms: Option<u64>,
    handler: crate::model::Handler,
    concurrency: usize,
) -> Registration {
    Registration {
        item: RegistrationItem::Task {
            task: crate::task::ErasedTask {
                id,
                retry,
                timeout_ms,
                handler,
            },
            concurrency,
        },
    }
}

#[cfg(feature = "napi")]
pub(crate) fn raw_workflow(id: String, steps: Vec<WorkflowStep>) -> Registration {
    Registration {
        item: RegistrationItem::Workflow { id, steps },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_conversion() {
        assert_eq!(chrono_free_iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(chrono_free_iso(1_700_000_000), "2023-11-14T22:13:20.000Z");
    }
}
