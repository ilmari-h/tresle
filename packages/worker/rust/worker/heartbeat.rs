use super::{Engine, WorkerIdentity, now};
use crate::{
    ProjectId,
    protocol::{
        self, PRESENCE_INTERVAL, PresenceTask, PresenceWorkflow, WORKERS_BUCKET, WorkerPresence,
    },
    task::UntypedTask,
    workflow_registry::WorkflowDefinition,
};
use std::sync::Arc;
use tokio::task::JoinHandle;
use tracing::{instrument::WithSubscriber, warn};

/// Keeps the presence record of one worker for one project in `WORKERS_BUCKET`.
pub(super) struct WorkerHeartbeat {
    engine: Arc<Engine>,
    record: WorkerPresence,
}

impl WorkerHeartbeat {
    pub(super) fn new(
        engine: &Arc<Engine>,
        identity: &WorkerIdentity,
        project: &ProjectId,
        tasks: &[(UntypedTask, usize)],
        workflows: &[WorkflowDefinition],
    ) -> Self {
        let record = WorkerPresence {
            worker_id: identity.worker_id.clone(),
            project_id: project.clone(),
            sdk: identity.sdk.into(),
            host: identity.host.clone(),
            pid: identity.pid,
            started_at: identity.started_at.clone(),
            updated_at: identity.started_at.clone(),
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
        };
        Self {
            engine: engine.clone(),
            record,
        }
    }

    /// Writes the record at each `PRESENCE_INTERVAL` until the worker stops, then deletes it.
    pub(super) fn spawn(self) -> JoinHandle<()> {
        let Self { engine, mut record } = self;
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
}
