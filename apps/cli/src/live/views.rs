use super::follow::View;
use crate::api::{Api, RunDetail, RunStatus, RunSummary};
use anyhow::Result;
use tresle_server::{FinishedStatus, HistoryEventKind, RunEvent, RunUpdate};

/// The runs of the project, newest first.
pub struct Runs {
    pub api: Api,
    /// The most runs to keep.
    pub limit: usize,
}

impl View for Runs {
    type Data = Vec<RunSummary>;

    async fn load(&self) -> Result<Vec<RunSummary>> {
        self.api.runs(self.limit).await
    }

    async fn apply(&self, runs: &mut Vec<RunSummary>, events: &[RunUpdate]) -> Result<()> {
        for update in events {
            let run_id = update.run_id.as_str();
            match runs.iter_mut().find(|run| run.run_id == run_id) {
                Some(run) => advance(run, &update.event),
                None => runs.push(self.api.run_without_outputs(run_id).await?.summary),
            }
        }
        runs.sort_by(|a, b| (&b.started_at, &b.run_id).cmp(&(&a.started_at, &a.run_id)));
        runs.truncate(self.limit);
        Ok(())
    }
}

/// Changes nothing if `run` already has the event. The steps of a run execute one after the other,
/// so the step number gives the counts.
fn advance(run: &mut RunSummary, event: &RunEvent) {
    let RunEvent::History(event) = event else {
        return;
    };
    if run.status.is_finished() {
        return;
    }
    if run.status == RunStatus::Queued {
        run.status = RunStatus::Running;
        run.started_at = event.timestamp().to_owned();
    }
    if let Some(node) = event.node() {
        let count = node.step as usize + 1;
        run.total = run.total.max(count);
        if let HistoryEventKind::TaskFinished(receipt) = &event.kind
            && receipt.status == FinishedStatus::Completed
        {
            run.completed = run.completed.max(count);
        }
    }
    if let Some(end) = event.run_end() {
        run.status = match end {
            FinishedStatus::Completed => RunStatus::Completed,
            FinishedStatus::Failed => RunStatus::Failed,
        };
        run.finished_at = Some(event.timestamp().to_owned());
    }
}

/// One run with no outputs of completed tasks.
pub struct Run {
    pub api: Api,
    pub run_id: String,
}

impl View for Run {
    type Data = RunDetail;

    async fn load(&self) -> Result<RunDetail> {
        self.api.run_without_outputs(&self.run_id).await
    }

    /// The events have no inputs and no errors, so this loads the run again.
    async fn apply(&self, run: &mut RunDetail, events: &[RunUpdate]) -> Result<()> {
        if events
            .iter()
            .any(|update| update.run_id.as_str() == self.run_id)
        {
            *run = self.load().await?;
        }
        Ok(())
    }
}
