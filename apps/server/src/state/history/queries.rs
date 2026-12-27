use super::{HistoryEvent, ProjectHistory, Run, payloads};
use crate::{
    ServerError,
    runs::{self, RunDetail, RunListResponse, RunPosition},
    state::{AppState, event_stitcher::RunEvent, queued_runs::QueuedRun},
};
use std::collections::{BTreeMap, HashSet};
use tresle_worker::{ExecutionId, ProjectId, ResultKey, RunId, TaskId, TaskResult, WorkflowId};

/// One page of the runs, newest first.
pub(crate) async fn list_runs(
    project_id: &ProjectId,
    app: &AppState,
    limit: usize,
    cursor: Option<&str>,
) -> Result<RunListResponse, ServerError> {
    let history = app.live.project(project_id)?.history().await?;
    let mut listed: Vec<(RunPosition, Run)> = history
        .runs()
        .filter_map(|run| {
            let started_at = runs::started_at(run)?;
            Some((RunPosition::new(started_at, run.id.as_str()), run))
        })
        .collect();
    listed.sort_by(|(a, _), (b, _)| b.cmp(a));

    let (page, next_cursor) = runs::page_of(&listed, limit, cursor);
    Ok(RunListResponse {
        runs: page
            .iter()
            .map(|(_, run)| runs::summary_of(project_id, *run))
            .collect(),
        next_cursor,
    })
}

/// The run, with durations at `now_ms`. `None` if the ID is not valid or the run has no
/// event. With `outputs` false, the completed tasks have no output. A failed task always has
/// its error.
pub(crate) async fn get_run(
    project_id: &ProjectId,
    app: &AppState,
    run_id: &str,
    now_ms: i64,
    outputs: bool,
) -> Result<Option<RunDetail>, ServerError> {
    let Ok(run_id) = RunId::try_from(run_id) else {
        return Ok(None);
    };
    let events = app
        .live
        .project(project_id)?
        .history()
        .await?
        .run(&run_id)
        .map(|run| run.events.to_vec());
    let Some(events) = events else {
        return Ok(None);
    };
    let run = Run {
        id: &run_id,
        events: &events,
    };
    let payloads = payloads::read(app.project(project_id)?, run, outputs).await?;
    let detail = runs::build_run_detail(project_id, run, payloads);
    Ok(Some(runs::add_duration(detail, now_ms)))
}

/// The stored result of one step. `None` if an ID is not valid or the store has no result.
pub(crate) async fn get_step(
    project_id: &ProjectId,
    app: &AppState,
    run_id: String,
    step: String,
) -> Result<Option<TaskResult>, ServerError> {
    let (Ok(run_id), Ok(execution_id)) = (RunId::try_from(run_id), ExecutionId::try_from(step))
    else {
        return Ok(None);
    };
    let key = ResultKey::new(project_id.clone(), run_id, execution_id);
    app.project(project_id)?
        .store
        .get(&key)
        .await
        .map_err(|error| ServerError::Worker(error.into()))
}

/// The lookups. The runs come in no fixed order.
impl ProjectHistory {
    pub(crate) fn run(&self, run_id: &RunId) -> Option<Run<'_>> {
        self.runs
            .get_key_value(run_id)
            .map(|(id, events)| Run { id, events })
    }

    pub(crate) fn runs(&self) -> impl Iterator<Item = Run<'_>> {
        self.runs.iter().map(|(id, events)| Run { id, events })
    }
}

// No route uses these lookups yet.
#[allow(dead_code)]
impl ProjectHistory {
    /// The runs of any version of the task, on its own or in a workflow.
    pub(crate) fn runs_of_task(&self, task_id: &TaskId) -> impl Iterator<Item = Run<'_>> {
        let run_ids: HashSet<&RunId> = self
            .by_task
            .get(task_id)
            .into_iter()
            .flat_map(BTreeMap::values)
            .flatten()
            .collect();
        run_ids.into_iter().filter_map(|run_id| self.run(run_id))
    }

    pub(crate) fn runs_of_task_version(
        &self,
        task_id: &TaskId,
        version: u32,
    ) -> impl Iterator<Item = Run<'_>> {
        self.by_task
            .get(task_id)
            .and_then(|versions| versions.get(&version))
            .into_iter()
            .flatten()
            .filter_map(|run_id| self.run(run_id))
    }

    /// The versions of the task that have a run, lowest first.
    pub(crate) fn versions_of_task(&self, task_id: &TaskId) -> impl Iterator<Item = u32> {
        self.by_task
            .get(task_id)
            .into_iter()
            .flat_map(|versions| versions.keys().copied())
    }

    /// The runs that a trigger of the workflow started. A nested workflow does not count.
    pub(crate) fn runs_of_workflow(
        &self,
        workflow_id: &WorkflowId,
    ) -> impl Iterator<Item = Run<'_>> {
        self.by_workflow
            .get(workflow_id)
            .into_iter()
            .flatten()
            .filter_map(|run_id| self.run(run_id))
    }
}

impl<'a> Run<'a> {
    /// The events without `Queued`.
    pub(crate) fn history(self) -> impl Iterator<Item = &'a HistoryEvent> {
        self.events.iter().filter_map(|event| match event {
            RunEvent::History(event) => Some(event),
            RunEvent::Queued(_) => None,
        })
    }

    /// `None` if the server never saw the run in the queue.
    pub(crate) fn queued(self) -> Option<&'a QueuedRun> {
        match self.events.first() {
            Some(RunEvent::Queued(run)) => Some(run),
            _ => None,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn events_of_task(self, task_id: &TaskId) -> impl Iterator<Item = &'a HistoryEvent> {
        self.history()
            .filter(move |event| event.node().is_some_and(|node| node.task_id == *task_id))
    }
}
