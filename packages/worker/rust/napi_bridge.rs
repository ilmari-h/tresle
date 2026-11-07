use crate::{
    RunId, RunningWorker, TaskId, Worker, WorkerConfig, WorkflowId,
    error::TaskError,
    model::{Handler, RetryPolicy},
    task::WorkflowStep,
    worker::{self, LogRecord, LogSink},
};
use napi::{
    Status,
    bindgen_prelude::{Buffer, Promise},
    threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode},
};
use napi_derive::napi;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

type AsyncBufferCallback = Arc<ThreadsafeFunction<Buffer, Promise<Buffer>, Buffer, Status, false>>;
type BufferCallback = Arc<ThreadsafeFunction<Buffer, (), Buffer, Status, false>>;

static INVOCATION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeRegistrations {
    tasks: Vec<NativeTask>,
    workflows: Vec<NativeWorkflow>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeTask {
    id: TaskId,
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
    dispatch: AsyncBufferCallback,
    cancel: BufferCallback,
    log: BufferCallback,
) -> napi::Result<NativeRunningWorker> {
    let config: WorkerConfig = serde_json::from_slice(&config)
        .map_err(|error| napi::Error::from_reason(format!("invalid worker config: {error}")))?;
    let registrations: NativeRegistrations = serde_json::from_slice(&registrations)
        .map_err(|error| napi::Error::from_reason(format!("invalid registrations: {error}")))?;
    let log_sink: LogSink = Arc::new(move |record: LogRecord| {
        if let Ok(bytes) = serde_json::to_vec(&record) {
            let _ = log.call(Buffer::from(bytes), ThreadsafeFunctionCallMode::NonBlocking);
        }
    });
    let mut native = Vec::with_capacity(registrations.tasks.len() + registrations.workflows.len());
    for task in registrations.tasks {
        let handler = js_handler(dispatch.clone(), cancel.clone());
        native.push(worker::raw_task(
            task.id,
            task.retry,
            task.timeout_ms,
            handler,
            task.concurrency,
        ));
    }
    for workflow in registrations.workflows {
        native.push(worker::raw_workflow(workflow.id, workflow.steps));
    }
    let running = Worker::from_parts(config, native, log_sink)
        .start()
        .await
        .map_err(to_napi_error)?;
    Ok(NativeRunningWorker { inner: running })
}

fn js_handler(dispatch: AsyncBufferCallback, cancel: BufferCallback) -> Handler {
    Arc::new(move |input, context| {
        let dispatch = dispatch.clone();
        let cancel = cancel.clone();
        Box::pin(async move {
            let invocation_id = INVOCATION_ID.fetch_add(1, Ordering::Relaxed).to_string();
            let invocation = Invocation {
                invocation_id: invocation_id.clone(),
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
            let promise = dispatch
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
