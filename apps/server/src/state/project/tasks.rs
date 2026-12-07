use super::Project;
use crate::ServerError;
use futures_util::TryStreamExt;
use serde::Serialize;
use tresle_results_store::TaskId;
use tresle_worker::protocol::{self, TASKS_STREAM};

/// One task version that has a consumer in `TRESLE_TASKS`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueueView {
    pub task_id: TaskId,
    pub version: u32,
    /// Messages that no worker took yet.
    pub pending: u64,
    /// Messages that a worker holds now.
    pub in_progress: usize,
    /// Live workers that register this task version.
    pub workers: usize,
}

#[derive(Serialize)]
pub struct TaskListResponse {
    pub tasks: Vec<TaskQueueView>,
}

impl Project {
    /// The queue of each task version.
    pub(crate) async fn tasks(&self) -> Result<TaskListResponse, ServerError> {
        let presences = self.presences().await?;
        let consumer_prefix = format!("{}_task_", self.id);
        let consumers: Vec<_> = self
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
            let Ok((_, task_id, version)) =
                protocol::parse_task_subject(&info.config.filter_subject)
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
            tasks.push(TaskQueueView {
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
}
