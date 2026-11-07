use super::{
    Engine, PredecessorOutput, ResolveExecution, TaskExecution, TaskInputEnvelope,
    append_workflow_terminal, commit_result, enqueue_next, load_predecessor_output, now, pull_loop,
    resolve_execution, upsert_consumer,
};
use crate::{
    TaskId,
    error::{ErrorInfo, WorkerError},
    protocol::{
        ADVISORIES_STREAM, IncomingTaskHeaders, REAPER_CONSUMER, RunTaskNode, TASKS_STREAM,
    },
    result_store::{ResultKey, TaskOutcome, TaskResult},
    run_plan::RunPlan,
};
use async_nats::jetstream::{self, AckKind};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::task::JoinHandle;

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
    pub(super) async fn start(engine: &Arc<Engine>) -> Result<JoinHandle<()>, WorkerError> {
        let consumer = upsert_consumer(
            engine,
            ADVISORIES_STREAM,
            REAPER_CONSUMER,
            None,
            REAPER_MAX_DELIVER,
        )
        .await?;
        let engine = engine.clone();
        Ok(tokio::spawn(async move {
            pull_loop(
                engine,
                REAPER_CONSUMER.into(),
                consumer,
                |engine, message| async move { Reaper { engine }.reap(message).await },
            )
            .await;
        }))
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
                let task_id = stored
                    .subject
                    .strip_prefix("tresle.task.")
                    .ok_or_else(|| WorkerError::protocol("a stored task has an invalid subject"))?
                    .parse::<TaskId>()
                    .map_err(WorkerError::protocol)?;
                let headers = IncomingTaskHeaders::read(Some(&stored.headers))?;

                let (execution, expanded) =
                    match resolve_execution(engine, &task_id, headers).await? {
                        ResolveExecution::Ready(execution) => (execution, true),
                        // No plan and no workflow definition: build step 0 from the headers.
                        ResolveExecution::WorkflowUnavailable {
                            run_id,
                            workflow_id,
                        } => {
                            let node = RunTaskNode {
                                node_id: format!("{run_id}:0"),
                                step: 0,
                                task_id,
                                parent_workflow_id: Some(workflow_id.clone()),
                                workflow_path: vec![workflow_id.clone()],
                                parent_node_id: None,
                            };
                            let plan = RunPlan {
                                workflow_id,
                                nodes: vec![node],
                            };
                            let execution = TaskExecution::Workflow {
                                run_id,
                                plan,
                                step: 0,
                                start: true,
                            };
                            (execution, false)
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
                let stored_result = commit_result(engine, &key, result).await?;

                // Start the next step on a completed result. Fail the workflow on a failure.
                match stored_result.outcome {
                    // Retry the advisory. The retry loads the full plan, which can start step 1.
                    TaskOutcome::Completed { .. } if !expanded => {
                        return Err(WorkerError::protocol(
                            "a step 0 result exists, but its run plan is not loaded",
                        ));
                    }
                    TaskOutcome::Completed { .. } => {
                        enqueue_next(engine, &execution).await?;
                    }
                    TaskOutcome::Failed { .. } => {
                        if let Some(workflow_id) = execution.workflow_id() {
                            let failed_node_id = execution.node().node_id;
                            append_workflow_terminal(
                                engine,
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
}
