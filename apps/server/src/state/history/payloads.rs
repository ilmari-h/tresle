use super::{FinishedStatus, HistoryEventKind, Run};
use crate::{
    ServerError,
    runs::Payloads,
    state::{ProjectConnection, queued_runs::QueuedRun},
};
use async_nats::jetstream::stream::RawMessageErrorKind;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use tresle_worker::{
    ExecutionId, ResultKey, RunId, TaskResult,
    protocol::{HISTORY_STREAM, IncomingTaskHeaders, TASKS_STREAM},
};

/// The most payload reads of one request that run at the same time.
const PAYLOAD_READS: usize = 16;
/// The most messages of one task version that a search for a queued input reads.
const QUEUE_SEARCH: usize = 1000;

enum Payload {
    RunInput(Option<Value>),
    TaskInput(String, Option<Value>),
    Result(String, Box<TaskResult>),
}

enum PayloadSource {
    QueuedInput(QueuedRun),
    RunInput { sequence: u64 },
    TaskInput { node_id: String, sequence: u64 },
    Result { node_id: String, step: u32 },
}

/// Reads the payloads of the run from NATS and the result store.
pub(super) async fn read(
    project: &ProjectConnection,
    run: Run<'_>,
    outputs: bool,
) -> Result<Payloads, ServerError> {
    let mut reads = stream::iter(payload_sources(run, outputs))
        .map(|source| async move {
            Ok::<_, ServerError>(match source {
                PayloadSource::QueuedInput(queued) => {
                    Payload::RunInput(read_queued_input(project, run.id, &queued).await?)
                }
                PayloadSource::RunInput { sequence } => {
                    Payload::RunInput(read_input(project, sequence).await?)
                }
                PayloadSource::TaskInput { node_id, sequence } => {
                    Payload::TaskInput(node_id, read_input(project, sequence).await?)
                }
                PayloadSource::Result { node_id, step } => {
                    let key = ResultKey::new(
                        project.id.clone(),
                        run.id.clone(),
                        ExecutionId::for_step(step),
                    );
                    let result = project
                        .store
                        .get(&key)
                        .await
                        .map_err(|error| ServerError::Worker(error.into()))?
                        .ok_or_else(|| ServerError::Config("this receipt has no result".into()))?;
                    Payload::Result(node_id, Box::new(result))
                }
            })
        })
        .buffer_unordered(PAYLOAD_READS);
    let mut payloads = Payloads::default();
    while let Some(payload) = reads.try_next().await? {
        match payload {
            Payload::RunInput(input) => payloads.run_input = input,
            Payload::TaskInput(node_id, input) => {
                payloads
                    .task_inputs
                    .extend(input.map(|input| (node_id, input)));
            }
            Payload::Result(node_id, result) => {
                payloads.results.insert(node_id, *result);
            }
        }
    }
    Ok(payloads)
}

/// One source for each task: its stored result, which includes the input, or its last start event.
fn payload_sources(run: Run, outputs: bool) -> Vec<PayloadSource> {
    if let (Some(queued), None) = (run.queued(), run.history().next()) {
        return vec![PayloadSource::QueuedInput(queued.clone())];
    }
    let mut run_input = None;
    let mut tasks = HashMap::<&str, PayloadSource>::new();
    for event in run.history() {
        let sequence = event.sequence;
        match &event.kind {
            HistoryEventKind::WorkflowStarted { .. } => {
                run_input = Some(PayloadSource::RunInput { sequence });
            }
            HistoryEventKind::TaskStarted { node, .. } => {
                // A worker can start a finished task again. The result stays the source.
                if !matches!(
                    tasks.get(node.node_id.as_str()),
                    Some(PayloadSource::Result { .. })
                ) {
                    let node_id = node.node_id.clone();
                    tasks.insert(
                        &node.node_id,
                        PayloadSource::TaskInput { node_id, sequence },
                    );
                }
            }
            HistoryEventKind::TaskFinished(receipt)
                if outputs || receipt.status == FinishedStatus::Failed =>
            {
                let node = &receipt.node;
                let source = PayloadSource::Result {
                    node_id: node.node_id.clone(),
                    step: node.step,
                };
                tasks.insert(&node.node_id, source);
            }
            _ => {}
        }
    }
    run_input.into_iter().chain(tasks.into_values()).collect()
}

/// The `input` field of the message in `TRESLE_HISTORY`. `None` if the message is gone.
async fn read_input(
    project: &ProjectConnection,
    sequence: u64,
) -> Result<Option<Value>, ServerError> {
    let stream = project
        .context
        .get_stream_no_info(HISTORY_STREAM)
        .await
        .map_err(ServerError::nats)?;
    match stream.get_raw_message(sequence).await {
        Ok(message) => Ok(input_of(&message.payload)),
        Err(error) if matches!(error.kind(), RawMessageErrorKind::NoMessageFound) => Ok(None),
        Err(error) => Err(ServerError::nats(error)),
    }
}

/// Finds the message of the run in `TRESLE_TASKS`. `None` if the message is gone, or if it is
/// not in the first `QUEUE_SEARCH` messages of its task version.
async fn read_queued_input(
    project: &ProjectConnection,
    run_id: &RunId,
    queued: &QueuedRun,
) -> Result<Option<Value>, ServerError> {
    let stream = project
        .context
        .get_stream_no_info(TASKS_STREAM)
        .await
        .map_err(ServerError::nats)?;
    let mut sequence = 1;
    for _ in 0..QUEUE_SEARCH {
        let message = match stream
            .get_first_raw_message_by_subject(&queued.subject, sequence)
            .await
        {
            Ok(message) => message,
            Err(error) if matches!(error.kind(), RawMessageErrorKind::NoMessageFound) => {
                return Ok(None);
            }
            Err(error) => return Err(ServerError::nats(error)),
        };
        if let Ok(
            IncomingTaskHeaders::Standalone { run_id: found }
            | IncomingTaskHeaders::WorkflowStart { run_id: found, .. },
        ) = IncomingTaskHeaders::read(Some(&message.headers))
            && found == *run_id
        {
            return Ok(input_of(&message.payload));
        }
        sequence = message.sequence + 1;
    }
    Ok(None)
}

fn input_of(payload: &[u8]) -> Option<Value> {
    #[derive(Deserialize)]
    struct Message {
        #[serde(default)]
        input: Option<Value>,
    }
    serde_json::from_slice::<Message>(payload).ok()?.input
}
