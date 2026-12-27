use crate::{
    ServerError,
    state::{AppState, worker_presence::queries::list_presences},
};
use futures_util::TryStreamExt;
use serde::Serialize;
use tresle_worker::protocol::{self, TASKS_STREAM};
use tresle_worker::{ProjectId, TaskId};
use utoipa::ToSchema;

/// One task version that a worker registered, now or in the past.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TaskRegistration {
    #[schema(value_type = String)]
    pub task_id: TaskId,
    pub version: u32,
    /// Messages that no worker took yet.
    pub pending: u64,
    /// Messages that a worker holds now.
    pub in_progress: usize,
    /// Live workers that register this task version.
    pub workers: usize,
}

#[derive(Serialize, ToSchema)]
pub struct TaskListResponse {
    pub tasks: Vec<TaskRegistration>,
}

/// The task registrations of the project, in the order of task ID and version.
pub(crate) async fn list_task_registrations(
    project_id: &ProjectId,
    app: &AppState,
) -> Result<TaskListResponse, ServerError> {
    let project = app.project(project_id)?;
    let presences = list_presences(project_id, app).await?;
    let consumer_prefix = format!("{}_task_", project_id);
    let consumers: Vec<_> = project
        .context
        .get_stream(TASKS_STREAM)
        .await
        .map_err(ServerError::nats)?
        .consumers()
        .try_filter(|info| std::future::ready(info.name.starts_with(&consumer_prefix)))
        .try_collect()
        .await
        .map_err(ServerError::nats)?;
    let mut tasks = Vec::with_capacity(consumers.len());
    for info in consumers {
        let Ok((_, task_id, version)) = protocol::parse_task_subject(&info.config.filter_subject)
        else {
            continue;
        };
        let workers = presences
            .iter()
            .filter(|presence| {
                presence
                    .tasks
                    .iter()
                    .any(|task| task.task_id == task_id && task.version == version)
            })
            .count();
        tasks.push(TaskRegistration {
            task_id,
            version,
            pending: info.num_pending,
            in_progress: info.num_ack_pending,
            workers,
        });
    }
    tasks.sort_by(|a, b| (a.task_id.as_str(), a.version).cmp(&(b.task_id.as_str(), b.version)));
    Ok(TaskListResponse { tasks })
}
