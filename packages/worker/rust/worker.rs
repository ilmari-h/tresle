use crate::{
    RunId, TaskId, WorkflowId,
    config::{AuthConfig, StreamMode, WorkerConfig},
    error::{ErrorInfo, TaskError, WorkerError},
    history::{NatsHistoryStore, ResultReceipt, ResultStatus},
    model::TaskContext,
    protocol::{
        self, ADVISORIES_STREAM, HISTORY_STREAM, IncomingTaskHeaders, PLANS_STREAM,
        REAPER_CONSUMER, RESULTS_STREAM, RunTaskNode, TASKS_STREAM,
    },
    result_store::{NatsResultsStore, ResultKey, ResultsStore, TaskOutcome, TaskResult},
    run_plan::{NatsRunPlanStore, RunPlan},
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

        let results_store = Arc::new(NatsResultsStore::new(context.clone()));
        let history_store = NatsHistoryStore::new(context.clone());
        let run_plan_store = NatsRunPlanStore::new(context.clone());
        let engine = Arc::new(Engine {
            client: client.clone(),
            context,
            results_store,
            history_store,
            run_plan_store,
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
    results_store: Arc<dyn ResultsStore>,
    history_store: NatsHistoryStore,
    run_plan_store: NatsRunPlanStore,
    config: WorkerConfig,
    workflows: HashMap<WorkflowId, Vec<WorkflowStep>>,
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
            name: RESULTS_STREAM.into(),
            subjects: vec!["tresle.result.>".into()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            max_age: DAY * 8,
            duplicate_window: DAY,
            ..Default::default()
        },
        StreamConfig {
            name: PLANS_STREAM.into(),
            subjects: vec!["tresle.plan.>".into()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            max_age: DAY * 8,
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
struct TaskInputEnvelope {
    input: Value,
}

#[derive(Clone, Debug)]
enum TaskExecution {
    Standalone {
        run_id: RunId,
        task_id: TaskId,
    },
    Workflow {
        run_id: RunId,
        plan: RunPlan,
        step: u32,
        start: bool,
    },
}

impl TaskExecution {
    fn run_id(&self) -> &RunId {
        match self {
            Self::Standalone { run_id, .. } | Self::Workflow { run_id, .. } => run_id,
        }
    }

    fn step(&self) -> u32 {
        match self {
            Self::Standalone { .. } => 0,
            Self::Workflow { step, .. } => *step,
        }
    }

    fn node(&self) -> RunTaskNode {
        match self {
            Self::Standalone { run_id, task_id } => RunTaskNode {
                node_id: format!("{run_id}:0"),
                step: 0,
                task_id: task_id.clone(),
                parent_workflow_id: None,
                workflow_path: vec![],
                parent_node_id: None,
            },
            Self::Workflow { plan, step, .. } => plan.nodes[*step as usize].clone(),
        }
    }

    fn workflow_id(&self) -> Option<&WorkflowId> {
        match self {
            Self::Standalone { .. } => None,
            Self::Workflow { plan, .. } => Some(&plan.workflow_id),
        }
    }

    fn is_workflow_start(&self) -> bool {
        matches!(self, Self::Workflow { start: true, .. })
    }

    fn is_workflow_step(&self) -> bool {
        matches!(self, Self::Workflow { start: false, .. })
    }
}

enum PredecessorOutput {
    Ready(Value),
    Pending(&'static str),
    Invalid(&'static str),
}

enum ResolveExecution {
    Ready(TaskExecution),
    WorkflowUnavailable(WorkflowId),
    PlanUnavailable(RunId),
    Invalid(String),
}

async fn resolve_execution(
    engine: &Engine,
    task_id: &TaskId,
    headers: IncomingTaskHeaders,
) -> Result<ResolveExecution, WorkerError> {
    match headers {
        IncomingTaskHeaders::Standalone { run_id } => {
            Ok(ResolveExecution::Ready(TaskExecution::Standalone {
                run_id,
                task_id: task_id.clone(),
            }))
        }
        IncomingTaskHeaders::WorkflowStart {
            run_id,
            workflow_id,
        } => {
            if let Some(plan) = engine.run_plan_store.get(&run_id).await? {
                if plan.workflow_id != workflow_id {
                    return Ok(ResolveExecution::Invalid(
                        "a workflow start names a different workflow than its run plan".to_string(),
                    ));
                }
                return Ok(resolve_workflow_execution(run_id, plan, 0, task_id, true));
            }
            let Some(steps) = engine.workflows.get(&workflow_id) else {
                return Ok(ResolveExecution::WorkflowUnavailable(workflow_id));
            };
            let Some(first) = steps.first() else {
                return Ok(ResolveExecution::Invalid(format!(
                    "workflow \"{workflow_id}\" has no tasks"
                )));
            };
            if &first.task_id != task_id {
                return Ok(ResolveExecution::Invalid(format!(
                    "task \"{task_id}\" is not the first task in workflow \"{workflow_id}\""
                )));
            }
            let nodes = steps
                .iter()
                .enumerate()
                .map(|(step, item)| RunTaskNode {
                    node_id: format!("{run_id}:{step}"),
                    step: step as u32,
                    task_id: item.task_id.clone(),
                    parent_workflow_id: item.workflow_path.last().cloned(),
                    workflow_path: item.workflow_path.clone(),
                    parent_node_id: (step > 0).then(|| format!("{run_id}:{}", step - 1)),
                })
                .collect::<Vec<_>>();
            let plan = engine
                .run_plan_store
                .put_if_absent(&run_id, RunPlan { workflow_id, nodes })
                .await?;
            Ok(resolve_workflow_execution(run_id, plan, 0, task_id, true))
        }
        IncomingTaskHeaders::WorkflowStep {
            run_id,
            workflow_id,
            step,
        } => {
            let Some(plan) = engine.run_plan_store.get(&run_id).await? else {
                return Ok(ResolveExecution::PlanUnavailable(run_id));
            };
            if plan.workflow_id != workflow_id {
                return Ok(ResolveExecution::Invalid(
                    "a workflow task names a different workflow than its run plan".to_string(),
                ));
            }
            Ok(resolve_workflow_execution(
                run_id, plan, step, task_id, false,
            ))
        }
    }
}

fn resolve_workflow_execution(
    run_id: RunId,
    plan: RunPlan,
    step: u32,
    task_id: &TaskId,
    start: bool,
) -> ResolveExecution {
    let Some(node) = plan.nodes.get(step as usize) else {
        return ResolveExecution::Invalid(format!("workflow step {step} is not in the run plan"));
    };
    if node.step != step || &node.task_id != task_id || node.node_id != format!("{run_id}:{step}") {
        return ResolveExecution::Invalid(
            "a workflow task does not match its run plan".to_string(),
        );
    }
    ResolveExecution::Ready(TaskExecution::Workflow {
        run_id,
        plan,
        step,
        start,
    })
}

async fn load_predecessor_output(
    history_store: &NatsHistoryStore,
    results_store: &dyn ResultsStore,
    execution: &TaskExecution,
) -> Result<PredecessorOutput, WorkerError> {
    let step = execution.step();
    if !execution.is_workflow_step() || step == 0 {
        return Ok(PredecessorOutput::Invalid(
            "the task is not a workflow continuation",
        ));
    }
    let key = ResultKey::for_step(execution.run_id(), step - 1);
    let Some(receipt) = history_store.get(&key).await? else {
        return Ok(PredecessorOutput::Pending(
            "the predecessor receipt is missing",
        ));
    };
    if receipt.status != ResultStatus::Completed {
        return Ok(PredecessorOutput::Invalid(
            "the predecessor did not complete successfully",
        ));
    }
    let Some(result) = results_store.get(&key).await? else {
        return Ok(PredecessorOutput::Pending(
            "the predecessor result is missing",
        ));
    };
    match result.outcome {
        TaskOutcome::Completed { output } => Ok(PredecessorOutput::Ready(output)),
        TaskOutcome::Failed { .. } => Ok(PredecessorOutput::Invalid(
            "the predecessor did not complete successfully",
        )),
    }
}

async fn execute_task(
    engine: Arc<Engine>,
    task: crate::task::ErasedTask,
    message: jetstream::Message,
) -> Result<(), WorkerError> {
    // Resolve the message into a standalone task or a validated workflow execution.
    let headers = match IncomingTaskHeaders::read(message.headers.as_ref()) {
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
    let execution = match resolve_execution(&engine, &task.id, headers).await? {
        ResolveExecution::Ready(execution) => execution,
        ResolveExecution::WorkflowUnavailable(workflow_id) => {
            engine.warn(format!(
                "worker cannot expand workflow \"{workflow_id}\" for task \"{}\"; requeuing",
                task.id
            ));
            message
                .ack_with(AckKind::Nak(Some(Duration::from_secs(1))))
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
        ResolveExecution::PlanUnavailable(run_id) => {
            engine.warn(format!(
                "worker cannot find the run plan for \"{run_id}\"; requeuing"
            ));
            message
                .ack_with(AckKind::Nak(Some(Duration::from_secs(1))))
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
        ResolveExecution::Invalid(error) => {
            engine.error(format!("dropping message {}: {error}", message.subject));
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
    };
    let attempt = message.info().map_err(WorkerError::nats)?.delivered as u32;
    let prefix = format!(
        "[{} {}#{} attempt {}]",
        task.id,
        execution.run_id(),
        execution.step(),
        attempt
    );

    // Standalone tasks and workflow starts use payload input.
    // Workflow continuations load input from the predecessor result below.
    let initial_input = if execution.is_workflow_step() {
        // Input will be loaded from results store, predecessor output.
        None
    } else {
        // Task input from message
        let envelope: TaskInputEnvelope =
            serde_json::from_slice(&message.payload).map_err(WorkerError::protocol)?;
        Some(envelope.input)
    };

    // Keep the NATS lease alive during store reads and task execution.
    let heartbeat = MessageHeartbeat::start(
        message.clone(),
        Duration::from_millis(engine.config.ack_wait_ms / 3),
    );

    // Record the workflow start before result recovery or task execution.
    if execution.is_workflow_start() {
        let workflow_id = execution
            .workflow_id()
            .ok_or_else(|| WorkerError::protocol("workflow start has no workflow ID"))?;
        let workflow_input = initial_input
            .clone()
            .ok_or_else(|| WorkerError::protocol("workflow start has no input"))?;
        append_event(
            &engine,
            json!({
                "eventId": format!("{}:{workflow_id}:workflow_started", execution.run_id()),
                "type": "workflow_started",
                "runId": execution.run_id(),
                "workflowId": workflow_id,
                "workflowPath": [workflow_id],
                "input": workflow_input,
                "at": now()
            }),
        )
        .await?;
        if attempt == 1 {
            engine.info(format!(
                "[workflow {workflow_id} {}] started",
                execution.run_id()
            ));
        }
    }

    let input = match initial_input {
        // Input was given in message (standalone task or workflow start)
        Some(input) => input,

        // Resolve the canonical task input. Requeue a continuation until its predecessor result is available.
        None => match load_predecessor_output(
            &engine.history_store,
            engine.results_store.as_ref(),
            &execution,
        )
        .await?
        {
            PredecessorOutput::Ready(output) => output,
            PredecessorOutput::Pending(reason) => {
                engine.warn(format!("{prefix} waiting: {reason}"));
                heartbeat.stop().await;
                message
                    .ack_with(AckKind::Nak(Some(Duration::from_secs(1))))
                    .await
                    .map_err(WorkerError::nats)?;
                return Ok(());
            }
            PredecessorOutput::Invalid(reason) => {
                engine.error(format!("dropping message {}: {reason}", message.subject));
                heartbeat.stop().await;
                message
                    .ack_with(AckKind::Term)
                    .await
                    .map_err(WorkerError::nats)?;
                return Ok(());
            }
        },
    };

    // Check if we already have a result.
    // A durable result wins over a redelivery. Repair its receipt and continue the workflow without task execution.
    let result_key = ResultKey::for_step(execution.run_id(), execution.step());
    if let Some(existing) = find_or_repair_committed_result(&engine, &result_key).await? {
        let status = match &existing.outcome {
            TaskOutcome::Completed { .. } => "completed",
            TaskOutcome::Failed { .. } => "failed",
        };
        engine.info(format!("{prefix} already {status}, skipping"));
        if matches!(existing.outcome, TaskOutcome::Completed { .. }) {
            enqueue_next(&engine, &execution).await?;
        }
        heartbeat.stop().await;
        message.double_ack().await.map_err(WorkerError::nats)?;
        return Ok(());
    }

    // Record the attempt (task start) and build the context before task execution.
    append_task_event(
        &engine,
        &execution,
        attempt,
        "task_started",
        Some(input.clone()),
    )
    .await?;
    let task_cancel = engine.stop.child_token();
    let context = TaskContext {
        task_id: task.id.clone(),
        run_id: execution.run_id().clone(),
        workflow_id: execution.workflow_id().cloned(),
        step: execution.step(),
        attempt,
        cancellation: task_cancel.clone(),
    };
    let result_input = input.clone();

    // Start task execution.
    // The erased handler validates input before it calls user task code.
    let work = (task.handler)(input, context);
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

    match result {
        Ok(output) => {
            // Store the full result and receipt before the next workflow step is published.
            let node = Some(execution.node());
            let result = TaskResult {
                input: result_input,
                outcome: TaskOutcome::Completed { output },
                attempt,
                at: now(),
                node,
            };
            let stored = commit_result(&engine, &result_key, result).await?;
            if matches!(stored.outcome, TaskOutcome::Completed { .. }) {
                enqueue_next(&engine, &execution).await?;
            }
            heartbeat.stop().await;
            message.double_ack().await.map_err(WorkerError::nats)?;
        }
        Err(error) => {
            if !error.non_retryable && attempt < task.retry.max_attempts {
                // Keep retryable failures out of the result store because a later attempt can succeed.
                let delay = Duration::from_millis(task.retry.delay_ms(attempt));
                engine.warn(format!(
                    "{prefix} failed, retrying in {}ms: {error}",
                    delay.as_millis()
                ));
                append_task_event(&engine, &execution, attempt, "task_retrying", None).await?;
                heartbeat.stop().await;
                message
                    .ack_with(AckKind::Nak(Some(delay)))
                    .await
                    .map_err(WorkerError::nats)?;
            } else {
                // Store the terminal failure and receipt before the workflow stops.
                engine.error(format!("{prefix} failed: {error}"));
                let node = Some(execution.node());
                let result = TaskResult {
                    input: result_input,
                    outcome: TaskOutcome::Failed { error: error.info },
                    attempt,
                    at: now(),
                    node,
                };
                let stored = commit_result(&engine, &result_key, result).await?;
                if matches!(stored.outcome, TaskOutcome::Completed { .. }) {
                    enqueue_next(&engine, &execution).await?;
                    heartbeat.stop().await;
                    message.double_ack().await.map_err(WorkerError::nats)?;
                } else {
                    if let Some(workflow_id) = execution.workflow_id() {
                        let failed_node_id = execution.node().node_id;
                        append_workflow_terminal(
                            &engine,
                            execution.run_id(),
                            workflow_id,
                            "workflow_failed",
                            Some(&failed_node_id),
                        )
                        .await?;
                    }
                    heartbeat.stop().await;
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

async fn find_or_repair_committed_result(
    engine: &Engine,
    key: &ResultKey,
) -> Result<Option<TaskResult>, WorkerError> {
    if let Some(receipt) = engine.history_store.get(key).await? {
        return load_receipt_result(engine, key, &receipt).await.map(Some);
    }
    let Some(result) = engine.results_store.get(key).await? else {
        return Ok(None);
    };
    let receipt = engine
        .history_store
        .put_if_absent(key, ResultReceipt::new(&result))
        .await?;
    validate_receipt(&receipt, &result)?;
    Ok(Some(result))
}

async fn commit_result(
    engine: &Engine,
    key: &ResultKey,
    result: TaskResult,
) -> Result<TaskResult, WorkerError> {
    let stored = engine.results_store.put_if_absent(key, result).await?;
    let receipt = engine
        .history_store
        .put_if_absent(key, ResultReceipt::new(&stored))
        .await?;
    validate_receipt(&receipt, &stored)?;
    Ok(stored)
}

async fn load_receipt_result(
    engine: &Engine,
    key: &ResultKey,
    receipt: &ResultReceipt,
) -> Result<TaskResult, WorkerError> {
    let result = engine
        .results_store
        .get(key)
        .await?
        .ok_or_else(|| WorkerError::protocol("this receipt has no result"))?;
    validate_receipt(receipt, &result)?;
    Ok(result)
}

fn validate_receipt(receipt: &ResultReceipt, result: &TaskResult) -> Result<(), WorkerError> {
    let status = ResultStatus::from(&result.outcome);
    if receipt.status != status {
        return Err(WorkerError::protocol(
            "the receipt status differs from the result status",
        ));
    }
    Ok(())
}

struct MessageHeartbeat {
    done: CancellationToken,
    handle: Option<JoinHandle<()>>,
}

impl MessageHeartbeat {
    fn start(message: jetstream::Message, interval: Duration) -> Self {
        let done = CancellationToken::new();
        let handle = tokio::spawn(run_heartbeat(message, interval, done.clone()));
        Self {
            done,
            handle: Some(handle),
        }
    }

    async fn stop(mut self) {
        self.done.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for MessageHeartbeat {
    fn drop(&mut self) {
        self.done.cancel();
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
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

async fn enqueue_next(engine: &Engine, execution: &TaskExecution) -> Result<(), WorkerError> {
    let TaskExecution::Workflow {
        run_id, plan, step, ..
    } = execution
    else {
        return Ok(());
    };
    let next_step = step + 1;
    let Some(node) = plan.nodes.get(next_step as usize) else {
        return append_workflow_terminal(
            engine,
            run_id,
            &plan.workflow_id,
            "workflow_completed",
            None,
        )
        .await;
    };
    let next_execution = TaskExecution::Workflow {
        run_id: run_id.clone(),
        plan: plan.clone(),
        step: next_step,
        start: false,
    };
    publish_task(engine, &node.task_id, &next_execution).await
}

async fn publish_task(
    engine: &Engine,
    task_id: &TaskId,
    execution: &TaskExecution,
) -> Result<(), WorkerError> {
    let TaskExecution::Workflow {
        run_id, plan, step, ..
    } = execution
    else {
        return Err(WorkerError::protocol(
            "a standalone task cannot be published as a workflow continuation",
        ));
    };
    let publish = PublishMessage::build()
        .payload(Bytes::new())
        .headers(protocol::workflow_step_headers(
            run_id,
            &plan.workflow_id,
            *step,
        ))
        .message_id(format!("{}:{}", run_id, step));
    engine
        .context
        .send_publish(protocol::task_subject(task_id), publish)
        .await
        .map_err(WorkerError::nats)?
        .await
        .map_err(WorkerError::nats)?;
    Ok(())
}

async fn append_event(engine: &Engine, event: Value) -> Result<(), WorkerError> {
    let run_id = event["runId"]
        .as_str()
        .ok_or_else(|| WorkerError::protocol("event has no runId"))?
        .parse::<RunId>()
        .map_err(WorkerError::protocol)?;
    let event_id = event["eventId"]
        .as_str()
        .ok_or_else(|| WorkerError::protocol("event has no eventId"))?;
    let subject = protocol::event_subject(&run_id, event_id);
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
    execution: &TaskExecution,
    attempt: u32,
    kind: &str,
    input: Option<Value>,
) -> Result<(), WorkerError> {
    let node = execution.node();
    let mut event = json!({
        "eventId": format!("{}:{}:{}", node.node_id, attempt, kind), "type": kind,
        "runId": execution.run_id(), "node": node, "attempt": attempt, "at": now()
    });
    if let Some(input) = input {
        event["input"] = input;
    }
    append_event(engine, event).await
}

async fn append_workflow_terminal(
    engine: &Engine,
    run_id: &RunId,
    workflow_id: &WorkflowId,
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
        let advisory: Advisory =
            serde_json::from_slice(&message.payload).map_err(WorkerError::protocol)?;
        let stream = engine
            .context
            .get_stream(TASKS_STREAM)
            .await
            .map_err(WorkerError::nats)?;
        if let Ok(stored) = stream.get_raw_message(advisory.stream_seq).await {
            let task_id = stored
                .subject
                .strip_prefix("tresle.task.")
                .ok_or_else(|| WorkerError::protocol("a stored task has an invalid subject"))?
                .parse::<TaskId>()
                .map_err(WorkerError::protocol)?;
            let headers = IncomingTaskHeaders::read(Some(&stored.headers))?;
            let execution = match resolve_execution(&engine, &task_id, headers).await? {
                ResolveExecution::Ready(execution) => execution,
                ResolveExecution::WorkflowUnavailable(workflow_id) => {
                    return Err(WorkerError::protocol(format!(
                        "worker cannot expand workflow \"{workflow_id}\""
                    )));
                }
                ResolveExecution::PlanUnavailable(run_id) => {
                    return Err(WorkerError::protocol(format!(
                        "worker cannot find the run plan for \"{run_id}\""
                    )));
                }
                ResolveExecution::Invalid(error) => {
                    return Err(WorkerError::protocol(error));
                }
            };
            let input = if execution.is_workflow_step() {
                match load_predecessor_output(
                    &engine.history_store,
                    engine.results_store.as_ref(),
                    &execution,
                )
                .await?
                {
                    PredecessorOutput::Ready(output) => output,
                    PredecessorOutput::Pending(reason) | PredecessorOutput::Invalid(reason) => {
                        return Err(WorkerError::protocol(reason));
                    }
                }
            } else {
                let envelope: TaskInputEnvelope =
                    serde_json::from_slice(&stored.payload).map_err(WorkerError::protocol)?;
                envelope.input
            };
            let key = ResultKey::for_step(execution.run_id(), execution.step());
            let result = TaskResult {
                input,
                outcome: TaskOutcome::Failed {
                    error: ErrorInfo {
                        name: "MaxDeliveriesExceeded".into(),
                        message: format!("no result after {} deliveries", advisory.deliveries),
                    },
                },
                attempt: advisory.deliveries,
                at: now(),
                node: Some(execution.node()),
            };
            let stored_result = commit_result(&engine, &key, result).await?;
            match stored_result.outcome {
                TaskOutcome::Completed { .. } => {
                    enqueue_next(&engine, &execution).await?;
                }
                TaskOutcome::Failed { .. } => {
                    if let Some(workflow_id) = execution.workflow_id() {
                        let failed_node_id = execution.node().node_id;
                        append_workflow_terminal(
                            &engine,
                            execution.run_id(),
                            workflow_id,
                            "workflow_failed",
                            Some(&failed_node_id),
                        )
                        .await?;
                    }
                }
            }
            stream
                .delete_message(advisory.stream_seq)
                .await
                .map_err(WorkerError::nats)?;
        }
        message.double_ack().await.map_err(WorkerError::nats)?;
        Ok(())
    }
    .await;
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
    let timestamp: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
    timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(feature = "napi")]
pub(crate) fn raw_task(
    id: TaskId,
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
pub(crate) fn raw_workflow(id: WorkflowId, steps: Vec<WorkflowStep>) -> Registration {
    Registration {
        item: RegistrationItem::Workflow { id, steps },
    }
}
