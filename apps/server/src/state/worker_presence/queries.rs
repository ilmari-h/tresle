use crate::{ServerError, runs::duration_ms, state::AppState};
use futures_util::TryStreamExt;
use serde::Serialize;
use tresle_worker::{
    ProjectId,
    protocol::{PresenceTask, PresenceWorkflow, WORKERS_BUCKET, WorkerPresence},
};
use utoipa::ToSchema;

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkerView {
    pub worker_id: String,
    /// `rust` or `typescript`.
    pub sdk: String,
    pub host: Option<String>,
    pub pid: u32,
    pub started_at: String,
    pub updated_at: String,
    pub uptime_ms: u64,
    pub tasks: Vec<PresenceTask>,
    pub workflows: Vec<PresenceWorkflow>,
}

#[derive(Serialize, ToSchema)]
pub struct WorkerListResponse {
    pub workers: Vec<WorkerView>,
}

/// The live workers, oldest first.
pub(crate) async fn list_workers(
    project_id: &ProjectId,
    app: &AppState,
    now_ms: i64,
) -> Result<WorkerListResponse, ServerError> {
    let mut workers: Vec<WorkerView> = list_presences(project_id, app)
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

/// The presence records of the live workers. An empty list if the bucket is missing.
pub(crate) async fn list_presences(
    project_id: &ProjectId,
    app: &AppState,
) -> Result<Vec<WorkerPresence>, ServerError> {
    let project = app.project(project_id)?;
    let Ok(bucket) = project.context.get_key_value(WORKERS_BUCKET).await else {
        return Ok(Vec::new());
    };
    let prefix = format!("{}.", project_id);
    let keys: Vec<String> = bucket
        .keys()
        .await
        .map_err(ServerError::nats)?
        .try_filter(|key| std::future::ready(key.starts_with(&prefix)))
        .try_collect()
        .await
        .map_err(ServerError::nats)?;
    let mut presences = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(value) = bucket.get(&key).await.map_err(ServerError::nats)? else {
            continue;
        };
        match serde_json::from_slice::<WorkerPresence>(&value) {
            Ok(presence) => presences.push(presence),
            Err(error) => tracing::warn!("invalid presence record {key}: {error}"),
        }
    }
    Ok(presences)
}
