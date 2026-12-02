use super::{Engine, now};
use crate::{
    ProjectId,
    protocol::{
        self, PRESENCE_INTERVAL, PresenceTask, PresenceWorkflow, WORKERS_BUCKET, WorkerPresence,
    },
    task::ErasedTask,
    workflow_registry::WorkflowDefinition,
};
use std::sync::Arc;
use tokio::task::JoinHandle;
use tracing::{instrument::WithSubscriber, warn};

/// The fields that all presence records of one worker share.
pub(super) struct WorkerIdentity {
    worker_id: String,
    sdk: &'static str,
    host: Option<String>,
    pid: u32,
    started_at: String,
}

impl WorkerIdentity {
    pub fn new(sdk: &'static str) -> Self {
        Self {
            worker_id: nanoid::nanoid!(),
            sdk,
            host: gethostname::gethostname().into_string().ok(),
            pid: std::process::id(),
            started_at: now(),
        }
    }

    pub fn record(
        &self,
        project: &ProjectId,
        tasks: &[(ErasedTask, usize)],
        workflows: &[WorkflowDefinition],
    ) -> WorkerPresence {
        WorkerPresence {
            worker_id: self.worker_id.clone(),
            project_id: project.clone(),
            sdk: self.sdk.into(),
            host: self.host.clone(),
            pid: self.pid,
            started_at: self.started_at.clone(),
            updated_at: self.started_at.clone(),
            tasks: tasks
                .iter()
                .map(|(task, concurrency)| PresenceTask {
                    task_id: task.id.clone(),
                    version: task.version,
                    concurrency: *concurrency,
                })
                .collect(),
            workflows: workflows
                .iter()
                .map(|definition| PresenceWorkflow {
                    workflow_id: definition.workflow_id.clone(),
                    version: definition.version.clone(),
                })
                .collect(),
        }
    }
}

/// Writes `record` to `WORKERS_BUCKET` at each `PRESENCE_INTERVAL` until the worker stops, then
/// deletes it.
pub(super) fn spawn_writer(engine: Arc<Engine>, mut record: WorkerPresence) -> JoinHandle<()> {
    let log_dispatch = engine.log_dispatch.clone();
    tokio::spawn(
        async move {
            let key = protocol::presence_key(&record.project_id, &record.worker_id);
            let bucket = match engine.context.get_key_value(WORKERS_BUCKET).await {
                Ok(bucket) => bucket,
                Err(error) => {
                    warn!("project {}: no presence: {error}", record.project_id);
                    return;
                }
            };
            let mut ticker = tokio::time::interval(PRESENCE_INTERVAL);
            loop {
                tokio::select! {
                    _ = engine.stop.cancelled() => break,
                    _ = ticker.tick() => {}
                }
                record.updated_at = now();
                let written = match serde_json::to_vec(&record) {
                    Ok(value) => bucket
                        .put(&key, value.into())
                        .await
                        .map(|_| ())
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(error.to_string()),
                };
                if let Err(error) = written {
                    warn!(
                        "project {}: cannot write the presence: {error}",
                        record.project_id
                    );
                }
            }
            let _ = bucket.delete(&key).await;
        }
        .with_subscriber(log_dispatch),
    )
}
