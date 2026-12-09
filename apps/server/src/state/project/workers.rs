use super::Project;
use crate::{ServerError, runs::duration_ms};
use serde::Serialize;
use tresle_worker::protocol::{PresenceTask, PresenceWorkflow};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerView {
    pub worker_id: String,
    pub sdk: String,
    pub host: Option<String>,
    pub pid: u32,
    pub started_at: String,
    pub updated_at: String,
    pub uptime_ms: u64,
    pub tasks: Vec<PresenceTask>,
    pub workflows: Vec<PresenceWorkflow>,
}

#[derive(Serialize)]
pub struct WorkerListResponse {
    pub workers: Vec<WorkerView>,
}

impl Project {
    /// The live workers, oldest first.
    pub(crate) async fn workers(&self, now_ms: i64) -> Result<WorkerListResponse, ServerError> {
        let mut workers: Vec<WorkerView> = self
            .presences()
            .await?
            .into_iter()
            .map(|presence| WorkerView {
                uptime_ms: duration_ms(&presence.started_at, None, now_ms),
                worker_id: presence.worker_id,
                sdk: presence.sdk,
                host: presence.host,
                pid: presence.pid,
                started_at: presence.started_at,
                updated_at: presence.updated_at,
                tasks: presence.tasks,
                workflows: presence.workflows,
            })
            .collect();
        workers.sort_by(|a, b| a.started_at.cmp(&b.started_at));
        Ok(WorkerListResponse { workers })
    }
}
