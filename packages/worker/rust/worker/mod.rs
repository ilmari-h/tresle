use crate::{
    ProjectId, RunId, TaskId, WorkflowId, WorkflowVersion,
    config::WorkerConfig,
    error::{TaskError, WorkerError},
    logging::default_dispatch,
    model::TaskContext,
    protocol::{self, IncomingTaskHeaders, RunTaskNode, TASKS_STREAM},
    task::{ErasedTask, Project, RegistrationItem},
    workflow_registry::{NatsWorkflowRegistry, WorkflowDefinition},
};
use async_nats::jetstream::{
    self, AckKind,
    consumer::{AckPolicy, PullConsumer, pull},
    message::PublishMessage,
};
use bytes::Bytes;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Mutex, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{Dispatch, Instrument, error, info, info_span, instrument::WithSubscriber, warn};
use tresle_results_store::{NatsResultsStore, ResultKey, ResultsStore, TaskOutcome, TaskResult};

use crate::nats::{connect, ensure_streams};

mod history;
mod presence;
mod reaper;
mod run_plan;

use history::{NatsHistoryStore, ResultReceipt, ResultStatus};
use reaper::Reaper;
use run_plan::RunPlan;

const PULL_EXPIRES: Duration = Duration::from_secs(2);

pub struct Worker {
    config: WorkerConfig,
    projects: Vec<Project>,
    log_dispatch: Option<Dispatch>,
    skip_check_in: bool,
    /// The SDK name in the presence record.
    sdk: &'static str,
}

impl Worker {
    pub fn new(config: WorkerConfig, projects: Vec<Project>) -> Self {
        Self {
            config,
            projects,
            log_dispatch: None,
            skip_check_in: false,
            sdk: "rust",
        }
    }

    #[cfg(feature = "napi")]
    pub(crate) fn from_parts(
        config: WorkerConfig,
        projects: Vec<Project>,
        log_dispatch: Dispatch,
        skip_check_in: bool,
    ) -> Self {
        Self {
            config,
            projects,
            log_dispatch: Some(log_dispatch),
            skip_check_in,
            sdk: "typescript",
        }
    }

    pub async fn start(self) -> Result<RunningWorker, WorkerError> {
        let log_dispatch = self.log_dispatch.clone().unwrap_or_else(default_dispatch);
        self.start_inner(log_dispatch.clone())
            .with_subscriber(log_dispatch)
            .await
    }

    async fn start_inner(self, log_dispatch: Dispatch) -> Result<RunningWorker, WorkerError> {
        // Reject a bad config or registration list before connecting.
        self.config.validate().map_err(WorkerError::Config)?;
        validate_projects(&self.projects)?;
        for project in &self.projects {
            project.connection.validate().map_err(|error| {
                WorkerError::Config(format!("project \"{}\": {error}", project.id))
            })?;
        }

        let stop = CancellationToken::new();
        let skip_check_in = self.skip_check_in;
        let identity = presence::WorkerIdentity::new(self.sdk);

        // Connect, check the streams, and check in for all projects. No poller starts before all pass.
        let connected = futures_util::future::join_all(self.projects.into_iter().map(|project| {
            connect_project(
                project,
                self.config.clone(),
                stop.clone(),
                log_dispatch.clone(),
                skip_check_in,
            )
        }))
        .await;
        let mut projects = Vec::new();
        let mut failure = None;
        for result in connected {
            match result {
                Ok(connected) => projects.push(connected),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        let engines: Vec<_> = projects.iter().map(|(engine, _)| engine.clone()).collect();
        let drain_all = || async {
            for engine in &engines {
                let _ = engine.client.drain().await;
            }
        };
        if let Some(error) = failure {
            drain_all().await;
            return Err(error);
        }

        // Register the workflows and create all consumers before any poller starts.
        let mut consumers = Vec::new();
        let mut presences = Vec::new();
        for (engine, project) in projects {
            let mut tasks = Vec::new();
            let mut workflows = Vec::new();
            for registration in project.registrations {
                match registration.item {
                    RegistrationItem::Task { task, concurrency } => {
                        tasks.push((task, concurrency));
                    }
                    RegistrationItem::Workflow { id, steps } => {
                        workflows.push(WorkflowDefinition::new(id, steps));
                    }
                }
            }
            presences.push((
                engine.clone(),
                identity.record(&project.id, &tasks, &workflows),
            ));
            let created = async {
                register_workflows(&engine, &project.id, workflows).await?;
                create_consumers(&engine, &project.id, tasks).await
            }
            .await;
            match created {
                Ok(created) => consumers.extend(created),
                Err(error) => {
                    drain_all().await;
                    return Err(error);
                }
            }
        }

        let mut pollers: Vec<_> = consumers.into_iter().flat_map(spawn_pollers).collect();
        // `pollers` also holds the presence writers, so `stop` waits until they delete their records.
        pollers.extend(
            presences
                .into_iter()
                .map(|(engine, record)| presence::spawn_writer(engine, record)),
        );
        info!("worker ready");
        Ok(RunningWorker {
            inner: Arc::new(RunningWorkerInner {
                engines,
                stop,
                log_dispatch,
                pollers: Mutex::new(Some(pollers)),
            }),
        })
    }
}

/// Connects `project`, checks its streams, and checks in with the tresle server.
async fn connect_project(
    project: Project,
    config: WorkerConfig,
    stop: CancellationToken,
    log_dispatch: Dispatch,
    skip_check_in: bool,
) -> Result<(Arc<Engine>, Project), WorkerError> {
    let connection = &project.connection;
    info!(
        "project {}: connecting to {}",
        project.id,
        connection.servers.join(", ")
    );
    let client = connect(connection).await?;
    let context = jetstream::new(client.clone());
    let engine = Arc::new(Engine {
        client,
        results_store: project
            .results_store
            .clone()
            .unwrap_or_else(|| Arc::new(NatsResultsStore::new(context.clone()))),
        history_store: NatsHistoryStore::new(context.clone()),
        workflow_registry: NatsWorkflowRegistry::new(context.clone()),
        context,
        config,
        stop,
        log_dispatch,
    });
    let checked = async {
        ensure_streams(&engine.context, connection.stream_mode()).await?;
        if !skip_check_in {
            tresle_results_store::checkin::check_in(
                &engine.client,
                &project.id,
                engine.results_store.as_ref(),
            )
            .await?;
            info!("project {}: checked in", project.id);
        }
        Ok::<_, WorkerError>(())
    }
    .await;
    if let Err(error) = checked {
        let _ = engine.client.drain().await;
        return Err(error);
    }
    Ok((engine, project))
}

async fn register_workflows(
    engine: &Engine,
    project: &ProjectId,
    workflows: Vec<WorkflowDefinition>,
) -> Result<(), WorkerError> {
    for definition in workflows {
        engine
            .workflow_registry
            .register(project, &definition)
            .await?;
        info!(
            "registered workflow {project}/{}@{}",
            definition.workflow_id, definition.version
        );
    }
    Ok(())
}

/// The consumers of one task, ready for its pollers.
struct TaskConsumers {
    engine: Arc<Engine>,
    project: ProjectId,
    task: ErasedTask,
    concurrency: usize,
    name: String,
    consumer: PullConsumer,
    reaper: Reaper,
}

/// Creates or updates the consumer and the reaper consumer of each task.
async fn create_consumers(
    engine: &Arc<Engine>,
    project: &ProjectId,
    tasks: Vec<(ErasedTask, usize)>,
) -> Result<Vec<TaskConsumers>, WorkerError> {
    let mut created = Vec::with_capacity(tasks.len());
    for (task, concurrency) in tasks {
        let name = protocol::task_consumer(project, &task.id, task.version);
        let consumer = upsert_consumer(
            engine,
            TASKS_STREAM,
            &name,
            Some(protocol::task_subject(project, &task.id, task.version)),
            task.retry.max_attempts as i64,
        )
        .await?;
        let reaper = Reaper::create(engine, project, &task, &name).await?;
        info!(
            "registered task {}/{}@v{} (concurrency {concurrency})",
            project, task.id, task.version
        );
        created.push(TaskConsumers {
            engine: engine.clone(),
            project: project.clone(),
            task,
            concurrency,
            name,
            consumer,
            reaper,
        });
    }
    Ok(created)
}

/// Starts the reaper poller and `concurrency` task pollers. Each poller runs one message at a time.
fn spawn_pollers(consumers: TaskConsumers) -> Vec<JoinHandle<()>> {
    let TaskConsumers {
        engine,
        project,
        task,
        concurrency,
        name,
        consumer,
        reaper,
    } = consumers;
    let mut pollers = vec![reaper.spawn()];
    for _ in 0..concurrency {
        let engine = engine.clone();
        let project = project.clone();
        let task = task.clone();
        let consumer = consumer.clone();
        let name = name.clone();
        let log_dispatch = engine.log_dispatch.clone();
        pollers.push(tokio::spawn(
            async move {
                run_poller(engine, name, consumer, move |engine, message| {
                    let project = project.clone();
                    let task = task.clone();
                    async move { execute_task(engine, project, task, message).await }
                })
                .await;
            }
            .with_subscriber(log_dispatch),
        ));
    }
    pollers
}

#[derive(Clone)]
pub struct RunningWorker {
    inner: Arc<RunningWorkerInner>,
}

struct RunningWorkerInner {
    engines: Vec<Arc<Engine>>,
    stop: CancellationToken,
    log_dispatch: Dispatch,
    /// The task pollers, the reaper pollers, and the presence writers.
    pollers: Mutex<Option<Vec<JoinHandle<()>>>>,
}

impl RunningWorker {
    pub async fn stop(&self) -> Result<(), WorkerError> {
        let log_dispatch = self.inner.log_dispatch.clone();
        self.stop_pollers().with_subscriber(log_dispatch).await
    }

    async fn stop_pollers(&self) -> Result<(), WorkerError> {
        self.inner.stop.cancel();
        if let Some(pollers) = self.inner.pollers.lock().await.take() {
            info!("worker stopping");
            for result in futures_util::future::join_all(pollers).await {
                if let Err(error) = result {
                    error!("poller failed: {error}");
                }
            }
            for engine in &self.inner.engines {
                engine.client.drain().await.map_err(WorkerError::nats)?;
            }
            info!("worker stopped");
        }
        Ok(())
    }
}

struct Engine {
    client: async_nats::Client,
    context: jetstream::Context,
    results_store: Arc<dyn ResultsStore>,
    history_store: NatsHistoryStore,
    workflow_registry: NatsWorkflowRegistry,
    config: WorkerConfig,
    stop: CancellationToken,
    log_dispatch: Dispatch,
}

fn validate_projects(projects: &[Project]) -> Result<(), WorkerError> {
    if projects
        .iter()
        .all(|project| project.registrations.is_empty())
    {
        return Err(WorkerError::Registration(
            "provide at least one task or workflow".into(),
        ));
    }
    let mut project_ids = HashSet::new();
    let mut seen = HashSet::<(&str, &'static str, &str)>::new();
    for project in projects {
        if !project_ids.insert(&project.id) {
            return Err(WorkerError::Registration(format!(
                "duplicate project \"{}\"",
                project.id
            )));
        }
        for registration in &project.registrations {
            let (kind, id) = match &registration.item {
                RegistrationItem::Task { task, concurrency } => {
                    if *concurrency == 0 {
                        return Err(WorkerError::Registration(
                            "concurrency must be an integer >= 1, got 0".into(),
                        ));
                    }
                    if task.version == 0 {
                        return Err(WorkerError::Registration(format!(
                            "task \"{}\": version must be at least 1",
                            task.id
                        )));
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
                    if let Some(step) = steps.iter().find(|step| step.task_version == 0) {
                        return Err(WorkerError::Registration(format!(
                            "workflow \"{id}\": task \"{}\" has version 0, use at least 1",
                            step.task_id
                        )));
                    }
                    ("workflow", id.as_str())
                }
            };
            if !seen.insert((project.id.as_str(), kind, id)) {
                return Err(WorkerError::Registration(format!(
                    "duplicate {kind} id \"{id}\" in project \"{}\"",
                    project.id
                )));
            }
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

async fn run_poller<F, Fut>(engine: Arc<Engine>, name: String, consumer: PullConsumer, handle: F)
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
                warn!(
                    "pull from {name} failed ({failures} in a row), retrying in {}ms: {error}",
                    delay.as_millis()
                );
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
            error!("handler for {subject} seq {sequence} threw: {error}");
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
        project: ProjectId,
        run_id: RunId,
        task_id: TaskId,
        task_version: u32,
    },
    Workflow {
        plan: RunPlan,
        step: u32,
    },
}

impl TaskExecution {
    fn project(&self) -> &ProjectId {
        match self {
            Self::Standalone { project, .. } => project,
            Self::Workflow { plan, .. } => &plan.project,
        }
    }

    fn result_key(&self) -> ResultKey {
        ResultKey::for_step(self.project(), self.run_id(), self.step())
    }

    fn run_id(&self) -> &RunId {
        match self {
            Self::Standalone { run_id, .. } => run_id,
            Self::Workflow { plan, .. } => &plan.run_id,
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
            Self::Standalone {
                run_id,
                task_id,
                task_version,
                ..
            } => RunTaskNode {
                node_id: format!("{run_id}:0"),
                step: 0,
                task_id: task_id.clone(),
                task_version: *task_version,
                workflow_version: None,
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

    fn workflow_version(&self) -> Option<&WorkflowVersion> {
        match self {
            Self::Standalone { .. } => None,
            Self::Workflow { plan, .. } => Some(&plan.version),
        }
    }

    fn is_workflow_start(&self) -> bool {
        matches!(self, Self::Workflow { step: 0, .. })
    }

    fn is_workflow_step(&self) -> bool {
        matches!(self, Self::Workflow { step: 1.., .. })
    }
}

enum PredecessorOutput {
    Ready(Value),
    Pending(&'static str),
    Invalid(&'static str),
}

enum ResolveExecution {
    Ready(TaskExecution),
    Invalid(String),
}

async fn resolve_execution(
    engine: &Engine,
    project: &ProjectId,
    task_id: &TaskId,
    task_version: u32,
    headers: IncomingTaskHeaders,
) -> Result<ResolveExecution, WorkerError> {
    let (run_id, workflow_id, version, step) = match headers {
        IncomingTaskHeaders::Standalone { run_id } => {
            // Standalone task, return
            return Ok(ResolveExecution::Ready(TaskExecution::Standalone {
                project: project.clone(),
                run_id,
                task_id: task_id.clone(),
                task_version,
            }));
        }

        // Workflow start or continuation
        IncomingTaskHeaders::WorkflowStart {
            run_id,
            workflow_id,
            version,
        } => (run_id, workflow_id, version, 0),
        IncomingTaskHeaders::WorkflowStep {
            run_id,
            workflow_id,
            version,
            step,
        } => (run_id, workflow_id, version, step),
    };

    // Load this workflows definition from TRESLE_WORKFLOWS, registered by *some* worker, not necessarily this one.
    let Some(definition) = engine
        .workflow_registry
        .get(project, &workflow_id, &version)
        .await?
    else {
        return Ok(ResolveExecution::Invalid(format!(
            "workflow \"{workflow_id}\" version {version} is not registered"
        )));
    };
    Ok(
        RunPlan::build(project.clone(), run_id, &definition).into_execution(
            step,
            task_id,
            task_version,
        ),
    )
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
    let key = ResultKey::for_step(execution.project(), execution.run_id(), step - 1);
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
    project: ProjectId,
    task: ErasedTask,
    message: jetstream::Message,
) -> Result<(), WorkerError> {
    // Resolve the message into a standalone task or a validated workflow execution.
    let headers = match IncomingTaskHeaders::read(message.headers.as_ref()) {
        Ok(headers) => headers,
        Err(error) => {
            error!("dropping message {}: {error}", message.subject);
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
    };
    let execution =
        match resolve_execution(&engine, &project, &task.id, task.version, headers).await? {
            ResolveExecution::Ready(execution) => execution,
            ResolveExecution::Invalid(error) => {
                error!("dropping message {}: {error}", message.subject);
                message
                    .ack_with(AckKind::Term)
                    .await
                    .map_err(WorkerError::nats)?;
                return Ok(());
            }
        };
    let attempt = message.info().map_err(WorkerError::nats)?.delivered as u32;
    let span = info_span!(
        "task",
        project = %project,
        task_id = %task.id,
        run_id = %execution.run_id()
    );
    run_task(engine, task, message, execution, attempt)
        .instrument(span)
        .await
}

async fn run_task(
    engine: Arc<Engine>,
    task: ErasedTask,
    message: jetstream::Message,
    execution: TaskExecution,
    attempt: u32,
) -> Result<(), WorkerError> {
    let max_attempts = task.retry.max_attempts;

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
            execution.project(),
            json!({
                "eventId": format!("{}:{workflow_id}:workflow_started", execution.run_id()),
                "type": "workflow_started",
                "runId": execution.run_id(),
                "workflowId": workflow_id,
                "workflowVersion": execution.workflow_version(),
                "workflowPath": [workflow_id],
                "input": workflow_input,
                "at": now()
            }),
        )
        .await?;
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
                warn!("waiting: {reason}");
                heartbeat.stop().await;
                message
                    .ack_with(AckKind::Nak(Some(Duration::from_secs(1))))
                    .await
                    .map_err(WorkerError::nats)?;
                return Ok(());
            }
            PredecessorOutput::Invalid(reason) => {
                error!("dropping message {}: {reason}", message.subject);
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
    let result_key = execution.result_key();
    if let Some(existing) = find_or_repair_committed_result(&engine, &result_key).await? {
        if existing.node.as_ref() != Some(&execution.node()) {
            error!(
                "dropping message {}: run \"{}\" step {} already has a result for a different task or workflow",
                message.subject,
                execution.run_id(),
                execution.step()
            );
            heartbeat.stop().await;
            message
                .ack_with(AckKind::Term)
                .await
                .map_err(WorkerError::nats)?;
            return Ok(());
        }
        let status = match &existing.outcome {
            TaskOutcome::Completed { .. } => "completed",
            TaskOutcome::Failed { .. } => "failed",
        };
        info!("already {status}, skipping");
        if matches!(existing.outcome, TaskOutcome::Completed { .. }) {
            enqueue_next(&engine, &execution).await?;
        }
        heartbeat.stop().await;
        message.double_ack().await.map_err(WorkerError::nats)?;
        return Ok(());
    }

    // Record the attempt (task start) and build the context before task execution.
    match execution.workflow_id() {
        Some(workflow_id) => {
            info!("started (attempt {attempt}/{max_attempts}, workflow {workflow_id})")
        }
        None => info!("started (attempt {attempt}/{max_attempts})"),
    }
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
        project_id: execution.project().clone(),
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
    let started_at = Instant::now();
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
            info!("completed in {}ms", started_at.elapsed().as_millis());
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
                warn!(
                    "failed (attempt {attempt}/{max_attempts}), retrying in {}ms: {}: {}",
                    delay.as_millis(),
                    error.info.name,
                    error.info.message
                );
                append_task_event(&engine, &execution, attempt, "task_retrying", None).await?;
                heartbeat.stop().await;
                message
                    .ack_with(AckKind::Nak(Some(delay)))
                    .await
                    .map_err(WorkerError::nats)?;
            } else {
                // Store the terminal failure and receipt before the workflow stops.
                let reason = if error.non_retryable {
                    "non-retryable"
                } else {
                    "attempts exhausted"
                };
                error!(
                    "failed (attempt {attempt}/{max_attempts}, {reason}): {}: {}",
                    error.info.name, error.info.message
                );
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
                            execution.project(),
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
    let TaskExecution::Workflow { plan, step } = execution else {
        return Ok(());
    };
    let next_step = step + 1;
    let Some(node) = plan.nodes.get(next_step as usize) else {
        return append_workflow_terminal(
            engine,
            &plan.project,
            &plan.run_id,
            &plan.workflow_id,
            "workflow_completed",
            None,
        )
        .await;
    };
    publish_step(engine, plan, node).await
}

async fn publish_step(
    engine: &Engine,
    plan: &RunPlan,
    node: &RunTaskNode,
) -> Result<(), WorkerError> {
    let publish = PublishMessage::build()
        .payload(Bytes::new())
        .headers(protocol::workflow_step_headers(
            &plan.run_id,
            &plan.workflow_id,
            &plan.version,
            node.step,
        ))
        .message_id(protocol::step_message_id(
            &plan.project,
            &plan.run_id,
            node.step,
        ));
    engine
        .context
        .send_publish(
            protocol::task_subject(&plan.project, &node.task_id, node.task_version),
            publish,
        )
        .await
        .map_err(WorkerError::nats)?
        .await
        .map_err(WorkerError::nats)?;
    Ok(())
}

async fn append_event(
    engine: &Engine,
    project: &ProjectId,
    event: Value,
) -> Result<(), WorkerError> {
    let run_id = event["runId"]
        .as_str()
        .ok_or_else(|| WorkerError::protocol("event has no runId"))?
        .parse::<RunId>()
        .map_err(WorkerError::protocol)?;
    let event_id = event["eventId"]
        .as_str()
        .ok_or_else(|| WorkerError::protocol("event has no eventId"))?;
    let subject = protocol::event_subject(project, &run_id, event_id);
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
    append_event(engine, execution.project(), event).await
}

async fn append_workflow_terminal(
    engine: &Engine,
    project: &ProjectId,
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
    append_event(engine, project, event).await
}

pub(crate) fn now() -> String {
    let timestamp: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
    timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(feature = "napi")]
pub(crate) fn raw_task(
    id: TaskId,
    version: u32,
    retry: crate::model::RetryPolicy,
    timeout_ms: Option<u64>,
    handler: crate::model::Handler,
    concurrency: usize,
) -> crate::task::Registration {
    crate::task::Registration {
        item: RegistrationItem::Task {
            task: ErasedTask {
                id,
                version,
                retry,
                timeout_ms,
                handler,
            },
            concurrency,
        },
    }
}

#[cfg(feature = "napi")]
pub(crate) fn raw_workflow(
    id: WorkflowId,
    steps: Vec<crate::task::WorkflowStep>,
) -> crate::task::Registration {
    crate::task::Registration {
        item: RegistrationItem::Workflow { id, steps },
    }
}
