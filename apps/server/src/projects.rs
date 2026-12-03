use crate::{Projects, ServerError, presence::read_presences};
use futures_util::TryStreamExt;
use serde::Serialize;
use std::collections::BTreeMap;
use tresle_results_store::{ProjectId, TaskId, WorkflowId, WorkflowVersion};
use tresle_worker::protocol::{self, TASKS_STREAM, WORKFLOWS_STREAM};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectView {
    pub project_id: ProjectId,
    /// Live workers that serve this project.
    pub workers: usize,
    pub tasks: Vec<TaskQueueView>,
    pub workflows: Vec<WorkflowVersionsView>,
}

/// One task version that has a consumer in `TRESLE_TASKS`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueueView {
    pub task_id: TaskId,
    pub version: u32,
    /// Messages that wait for a poller.
    pub pending: u64,
    /// Messages that a poller holds now.
    pub in_progress: usize,
    /// Open pull requests of the pollers of all workers.
    pub waiting_pulls: usize,
    /// Live workers that register this task version.
    pub workers: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowVersionsView {
    pub workflow_id: WorkflowId,
    /// All versions in `TRESLE_WORKFLOWS`.
    pub versions: Vec<WorkflowVersion>,
}

#[derive(Serialize)]
pub struct ProjectListResponse {
    pub projects: Vec<ProjectView>,
}

pub(crate) async fn list_projects(projects: &Projects) -> Result<ProjectListResponse, ServerError> {
    let mut views = Vec::with_capacity(projects.len());
    for (id, project) in projects.iter() {
        let presences = read_presences(id, project).await?;

        let consumer_prefix = format!("{id}_task_");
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
                waiting_pulls: info.num_waiting,
                workers,
            });
        }
        tasks.sort_by(|a, b| (a.task_id.as_str(), a.version).cmp(&(b.task_id.as_str(), b.version)));

        let subjects: Vec<(String, usize)> = project
            .context
            .get_stream(WORKFLOWS_STREAM)
            .await
            .map_err(ServerError::nats)?
            .info_with_subjects(format!("tresle.workflow.{id}.>"))
            .await
            .map_err(ServerError::nats)?
            .try_collect()
            .await
            .map_err(ServerError::nats)?;
        let mut workflows = BTreeMap::<String, Vec<WorkflowVersion>>::new();
        for (subject, _) in subjects {
            let Some((workflow_id, version)) = subject
                .strip_prefix(&format!("tresle.workflow.{id}."))
                .and_then(|rest| rest.split_once('.'))
            else {
                continue;
            };
            if let Ok(version) = version.parse() {
                workflows
                    .entry(workflow_id.into())
                    .or_default()
                    .push(version);
            }
        }
        let workflows = workflows
            .into_iter()
            .filter_map(|(workflow_id, mut versions)| {
                versions.sort_by(|a, b| a.as_str().cmp(b.as_str()));
                Some(WorkflowVersionsView {
                    workflow_id: workflow_id.parse().ok()?,
                    versions,
                })
            })
            .collect();

        views.push(ProjectView {
            project_id: id.clone(),
            workers: presences.len(),
            tasks,
            workflows,
        });
    }
    views.sort_by(|a, b| a.project_id.as_str().cmp(b.project_id.as_str()));
    Ok(ProjectListResponse { projects: views })
}
