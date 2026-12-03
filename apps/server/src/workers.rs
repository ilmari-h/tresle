use crate::{Projects, ServerError, presence::read_presences, runs::duration_ms};
use serde::Serialize;
use std::collections::BTreeMap;
use tresle_results_store::ProjectId;
use tresle_worker::protocol::{PresenceTask, PresenceWorkflow};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerView {
    pub worker_id: String,
    pub sdk: String,
    pub host: Option<String>,
    pub pid: u32,
    pub started_at: String,
    /// The latest presence write of any project of this worker.
    pub updated_at: String,
    pub uptime_ms: u64,
    pub projects: Vec<WorkerProjectView>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerProjectView {
    pub project_id: ProjectId,
    pub tasks: Vec<PresenceTask>,
    pub workflows: Vec<PresenceWorkflow>,
}

#[derive(Serialize)]
pub struct WorkerListResponse {
    pub workers: Vec<WorkerView>,
}

/// The live workers of all projects, oldest first. A worker with more than one project is one entry.
pub(crate) async fn list_workers(
    projects: &Projects,
    now_ms: i64,
) -> Result<WorkerListResponse, ServerError> {
    let mut workers = BTreeMap::<String, WorkerView>::new();
    for (id, project) in projects.iter() {
        for presence in read_presences(id, project).await? {
            let worker = workers
                .entry(presence.worker_id.clone())
                .or_insert_with(|| WorkerView {
                    worker_id: presence.worker_id.clone(),
                    sdk: presence.sdk.clone(),
                    host: presence.host.clone(),
                    pid: presence.pid,
                    started_at: presence.started_at.clone(),
                    updated_at: presence.updated_at.clone(),
                    uptime_ms: duration_ms(&presence.started_at, None, now_ms),
                    projects: Vec::new(),
                });
            if presence.updated_at > worker.updated_at {
                worker.updated_at = presence.updated_at.clone();
            }
            worker.projects.push(WorkerProjectView {
                project_id: presence.project_id,
                tasks: presence.tasks,
                workflows: presence.workflows,
            });
        }
    }
    let mut workers: Vec<_> = workers.into_values().collect();
    for worker in &mut workers {
        worker
            .projects
            .sort_by(|a, b| a.project_id.as_str().cmp(b.project_id.as_str()));
    }
    workers.sort_by(|a, b| a.started_at.cmp(&b.started_at));
    Ok(WorkerListResponse { workers })
}
