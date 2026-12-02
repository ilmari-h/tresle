use super::{
    Engine, PredecessorOutput, ResolveExecution, TaskInputEnvelope, append_workflow_terminal,
    commit_result, enqueue_next, load_predecessor_output, now, resolve_execution, run_poller,
    upsert_consumer,
};
use crate::{
    error::{ErrorInfo, WorkerError},
    protocol::{self, ADVISORIES_STREAM, IncomingTaskHeaders, TASKS_STREAM},
};
use async_nats::jetstream::{self, AckKind};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::task::JoinHandle;
use tracing::instrument::WithSubscriber;
use tresle_results_store::{TaskOutcome, TaskResult};

const REAPER_MAX_DELIVER: i64 = 20;
const REAPER_RETRY_DELAY: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
struct Advisory {
    stream_seq: u64,
    deliveries: u32,
}

pub(super) struct Reaper {
    engine: Arc<Engine>,
}

impl Reaper {
    pub(super) async fn start(
        engine: &Arc<Engine>,
        name: String,
        task_consumer: &str,
    ) -> Result<JoinHandle<()>, WorkerError> {
        let consumer = upsert_consumer(
            engine,
            ADVISORIES_STREAM,
            &name,
            Some(protocol::max_deliveries_advisory(task_consumer)),
            REAPER_MAX_DELIVER,
        )
        .await?;
        let engine = engine.clone();
        let log_dispatch = engine.log_dispatch.clone();
        Ok(tokio::spawn(
            async move {
                run_poller(engine, name, consumer, |engine, message| async move {
                    Reaper { engine }.reap(message).await
                })
                .await;
            }
            .with_subscriber(log_dispatch),
        ))
    }

    // Stores a failed result for a task message that used all its deliveries, then deletes it.
    async fn reap(&self, message: jetstream::Message) -> Result<(), WorkerError> {
        let engine = self.engine.as_ref();
        let result: Result<(), WorkerError> = async {
            let advisory: Advisory =
                serde_json::from_slice(&message.payload).map_err(WorkerError::protocol)?;
            let stream = engine
                .context
                .get_stream(TASKS_STREAM)
                .await
                .map_err(WorkerError::nats)?;

            // Load the task message. Skip it when an earlier reap already deleted it.
            if let Ok(stored) = stream.get_raw_message(advisory.stream_seq).await {
                let (project, task_id, task_version) =
                    protocol::parse_task_subject(&stored.subject)?;
                let headers = IncomingTaskHeaders::read(Some(&stored.headers))?;

                let execution =
                    match resolve_execution(engine, &project, &task_id, task_version, headers)
                        .await?
                    {
                        ResolveExecution::Ready(execution) => execution,
                        ResolveExecution::Invalid(error) => {
                            return Err(WorkerError::protocol(error));
                        }
                    };

                // Get the input: the previous step output in a workflow, else the payload.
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

                // Store the failed result. If a result already exists, keep it and use it instead.
                let key = execution.result_key();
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
                let stored_result = commit_result(engine, &key, result).await?;

                // Start the next step on a completed result. Fail the workflow on a failure.
                match stored_result.outcome {
                    TaskOutcome::Completed { .. } => {
                        enqueue_next(engine, &execution).await?;
                    }
                    TaskOutcome::Failed { .. } => {
                        if let Some(workflow_id) = execution.workflow_id() {
                            let failed_node_id = execution.node().node_id;
                            append_workflow_terminal(
                                engine,
                                execution.project(),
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
            tracing::error!("reaper: could not handle advisory, retrying: {error}");
            message
                .ack_with(AckKind::Nak(Some(REAPER_RETRY_DELAY)))
                .await
                .map_err(WorkerError::nats)?;
        }
        Ok(())
    }
}
