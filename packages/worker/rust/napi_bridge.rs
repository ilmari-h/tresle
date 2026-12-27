use crate::{
    ProjectId, ResultKey, ResultsStore, ResultsStoreError, RunId, RunningWorker, TaskId,
    TaskResult, Worker, WorkerConfig, WorkflowId,
    config::ConnectionConfig,
    error::TaskError,
    logging::{self, Line, LineSink},
    model::Handler,
    task::Project,
    tresle_tasks::{RetryPolicy, WorkflowStep},
    worker,
};
use async_trait::async_trait;
use napi::{
    Status,
    bindgen_prelude::{Buffer, Promise},
    threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode},
};
use napi_derive::napi;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

// The last `true` makes the callbacks weak: they do not keep the Node.js event loop alive.
type AsyncBufferCallback =
    Arc<ThreadsafeFunction<Buffer, Promise<Buffer>, Buffer, Status, false, true>>;
type BufferCallback = Arc<ThreadsafeFunction<Buffer, (), Buffer, Status, false, true>>;

static INVOCATION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeProject {
    project: ProjectId,
    connection: ConnectionConfig,
    /// The JS worker has a result store for this project.
    #[serde(default)]
    custom_result_store: bool,
    tasks: Vec<NativeTask>,
    workflows: Vec<NativeWorkflow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeTask {
    id: TaskId,
    version: u32,
    #[serde(default)]
    retry: RetryPolicy,
    timeout_ms: Option<u64>,
    concurrency: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeWorkflow {
    id: WorkflowId,
    steps: Vec<WorkflowStep>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Invocation {
    invocation_id: String,
    project_id: ProjectId,
    task_id: TaskId,
    run_id: RunId,
    workflow_id: Option<WorkflowId>,
    step: u32,
    attempt: u32,
    input: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BridgeResult {
    ok: bool,
    output: Option<Value>,
    error: Option<BridgeError>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BridgeError {
    name: String,
    message: String,
    non_retryable: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase", tag = "operation")]
enum ResultStoreRequest {
    Get { key: ResultKey },
    PutIfAbsent { key: ResultKey, result: TaskResult },
    Delete { key: ResultKey },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResultStoreResponse {
    ok: bool,
    #[serde(default)]
    value: Value,
    error: Option<ResultStoreBridgeError>,
}

#[derive(Deserialize)]
struct ResultStoreBridgeError {
    kind: String,
    message: String,
}

struct JsResultsStore {
    callback: AsyncBufferCallback,
}

impl JsResultsStore {
    async fn call<T: for<'de> Deserialize<'de>>(
        &self,
        request: ResultStoreRequest,
    ) -> Result<T, ResultsStoreError> {
        let payload = serde_json::to_vec(&request)
            .map(Buffer::from)
            .map_err(|error| ResultsStoreError::Serialization(error.to_string()))?;
        let promise = self
            .callback
            .call_async_catch(payload)
            .await
            .map_err(|error| ResultsStoreError::Backend(error.to_string()))?;
        let response = promise
            .await
            .map_err(|error| ResultsStoreError::Backend(error.to_string()))?;
        let response: ResultStoreResponse = serde_json::from_slice(&response)
            .map_err(|error| ResultsStoreError::Serialization(error.to_string()))?;
        if !response.ok {
            let error = response.error.unwrap_or(ResultStoreBridgeError {
                kind: "backend".into(),
                message: "the result store failed without error details".into(),
            });
            return Err(match error.kind.as_str() {
                "serialization" => ResultsStoreError::Serialization(error.message),
                _ => ResultsStoreError::Backend(error.message),
            });
        }
        serde_json::from_value(response.value)
            .map_err(|error| ResultsStoreError::Serialization(error.to_string()))
    }
}

#[async_trait]
impl ResultsStore for JsResultsStore {
    async fn get(&self, key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError> {
        self.call(ResultStoreRequest::Get { key: key.clone() })
            .await
    }

    async fn put_if_absent(
        &self,
        key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError> {
        self.call(ResultStoreRequest::PutIfAbsent {
            key: key.clone(),
            result,
        })
        .await
    }

    async fn delete(&self, key: &ResultKey) -> Result<(), ResultsStoreError> {
        self.call(ResultStoreRequest::Delete { key: key.clone() })
            .await
    }
}

#[napi]
pub struct NativeRunningWorker {
    inner: RunningWorker,
}

#[napi]
impl NativeRunningWorker {
    #[napi]
    pub async fn stop(&self) -> napi::Result<()> {
        self.inner.stop().await.map_err(to_napi_error)
    }
}

#[napi]
pub async fn start_worker(
    config: Buffer,
    registrations: Buffer,
    run_task: AsyncBufferCallback,
    cancel: BufferCallback,
    log: BufferCallback,
    result_store: Option<AsyncBufferCallback>,
    skip_check_in: bool,
) -> napi::Result<NativeRunningWorker> {
    let config: WorkerConfig = serde_json::from_slice(&config)
        .map_err(|error| napi::Error::from_reason(format!("invalid worker config: {error}")))?;
    let registrations: Vec<NativeProject> = serde_json::from_slice(&registrations)
        .map_err(|error| napi::Error::from_reason(format!("invalid registrations: {error}")))?;
    let log_sink: LineSink = Arc::new(move |line: Line<'_>| {
        let level = match line.level {
            tracing::Level::ERROR => "error",
            tracing::Level::WARN => "warn",
            _ => "info",
        };
        let record = json!({ "level": level, "scope": line.scope, "message": line.message });
        if let Ok(bytes) = serde_json::to_vec(&record) {
            let _ = log.call(Buffer::from(bytes), ThreadsafeFunctionCallMode::NonBlocking);
        }
    });
    let mut projects = Vec::with_capacity(registrations.len());
    for native in registrations {
        let mut entries = Vec::with_capacity(native.tasks.len() + native.workflows.len());
        for task in native.tasks {
            entries.push(worker::raw_task(
                task.id,
                task.version,
                task.retry,
                task.timeout_ms,
                js_handler(run_task.clone(), cancel.clone()),
                task.concurrency,
            ));
        }
        for workflow in native.workflows {
            entries.push(worker::raw_workflow(workflow.id, workflow.steps));
        }
        let results_store = match (&result_store, native.custom_result_store) {
            (Some(callback), true) => Some(Arc::new(JsResultsStore {
                callback: callback.clone(),
            }) as Arc<dyn ResultsStore>),
            (None, true) => {
                return Err(napi::Error::from_reason(format!(
                    "project \"{}\" has a result store, but the worker gave no result store callback",
                    native.project
                )));
            }
            (_, false) => None,
        };
        projects.push(Project {
            id: native.project,
            registrations: entries,
            connection: native.connection,
            results_store,
        });
    }
    let running = Worker::from_parts(config, projects, logging::dispatch(log_sink), skip_check_in)
        .start()
        .await
        .map_err(to_napi_error)?;
    Ok(NativeRunningWorker { inner: running })
}

fn js_handler(run_task: AsyncBufferCallback, cancel: BufferCallback) -> Handler {
    Arc::new(move |input, context| {
        let run_task = run_task.clone();
        let cancel = cancel.clone();
        Box::pin(async move {
            let invocation_id = INVOCATION_ID.fetch_add(1, Ordering::Relaxed).to_string();
            let invocation = Invocation {
                invocation_id: invocation_id.clone(),
                project_id: context.project_id.clone(),
                task_id: context.task_id.clone(),
                run_id: context.run_id,
                workflow_id: context.workflow_id,
                step: context.step,
                attempt: context.attempt,
                input,
            };
            let payload = serde_json::to_vec(&invocation)
                .map(Buffer::from)
                .map_err(|error| TaskError::named("BridgeError", error.to_string(), false))?;
            let cancellation = context.cancellation.clone();
            let notifier = tokio::spawn(async move {
                cancellation.cancelled().await;
                let _ = cancel.call(
                    Buffer::from(invocation_id.into_bytes()),
                    ThreadsafeFunctionCallMode::NonBlocking,
                );
            });
            let promise = run_task
                .call_async_catch(payload)
                .await
                .map_err(|error| TaskError::named("BridgeError", error.to_string(), false))?;
            let response = promise
                .await
                .map_err(|error| TaskError::named("BridgeError", error.to_string(), false));
            notifier.abort();
            let response = response?;
            let result: BridgeResult = serde_json::from_slice(&response).map_err(|error| {
                TaskError::named(
                    "BridgeError",
                    format!("invalid task response: {error}"),
                    false,
                )
            })?;
            if result.ok {
                Ok(result.output.unwrap_or(Value::Null))
            } else {
                let error = result.error.unwrap_or(BridgeError {
                    name: "Error".into(),
                    message: "task failed without error details".into(),
                    non_retryable: false,
                });
                Err(TaskError::named(
                    error.name,
                    error.message,
                    error.non_retryable,
                ))
            }
        })
    })
}

fn to_napi_error(error: impl std::fmt::Display) -> napi::Error {
    napi::Error::from_reason(error.to_string())
}
