use super::Project;
use crate::{
    ServerError,
    runs::{self, RunDetail, RunListResponse, RunMessage, RunSummary, TaskStatus},
};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::warn;
use tresle_worker::{ExecutionId, ResultKey, RunId};

const REFRESH: Duration = Duration::from_secs(10);

/// The last run list of the project that loaded without an error. Newest first.
#[derive(Default)]
pub(crate) struct RunList(RwLock<Option<Arc<Vec<RunSummary>>>>);

impl Project {
    /// One page of the cached run list. Only before the first refresh does it wait for a load.
    pub(crate) async fn runs(
        &self,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<RunListResponse, ServerError> {
        let cached = self.run_list.0.read().await.clone();
        let runs = match cached {
            Some(runs) => runs,
            None => {
                let runs = Arc::new(self.load_runs().await?);
                *self.run_list.0.write().await = Some(runs.clone());
                runs
            }
        };
        Ok(runs::page_of(&runs, limit, cursor))
    }

    /// Loads the run list now, then again `REFRESH` after each load. A failed load keeps the
    /// old list.
    pub(crate) async fn refresh_runs(self: Arc<Self>, stop: CancellationToken) {
        loop {
            match self.load_runs().await {
                Ok(runs) => *self.run_list.0.write().await = Some(Arc::new(runs)),
                Err(error) => warn!(
                    "run list refresh of project \"{}\" failed, the old list stays: {error}",
                    self.id
                ),
            }
            tokio::select! {
                _ = stop.cancelled() => return,
                _ = tokio::time::sleep(REFRESH) => {}
            }
        }
    }

    async fn load_runs(&self) -> Result<Vec<RunSummary>, ServerError> {
        let mut runs = runs::run_list(self.read_history(">").await?);
        let known: HashSet<String> = runs.iter().map(|run| run.run_id.clone()).collect();
        runs.extend(
            self.queued_runs()
                .await?
                .into_iter()
                .map(|queued| queued.summary)
                .filter(|run| !known.contains(&run.run_id)),
        );
        runs.sort_by(|a, b| b.started_at.cmp(&a.started_at));
        Ok(runs)
    }

    /// The run, with durations at `now_ms`. `None` if the ID is not valid or the run has no
    /// message. With `outputs` false, the completed tasks have no output and the read uses only
    /// `TRESLE_HISTORY`. A failed task always has its error.
    pub(crate) async fn run(
        &self,
        run_id: &str,
        now_ms: i64,
        outputs: bool,
    ) -> Result<Option<RunDetail>, ServerError> {
        // The ID goes into a subject filter, so "." "*" and ">" must not get through.
        let Ok(run_id) = RunId::try_from(run_id) else {
            return Ok(None);
        };
        let messages = self.read_history(&format!("{run_id}.>")).await?;

        let mut resolved = Vec::with_capacity(messages.len());
        for message in messages {
            if runs::is_event(&message.value) {
                if let Some(event) = runs::parse_event(message.value) {
                    resolved.push(RunMessage::Event(event));
                }
                continue;
            }
            if !outputs
                && let Some(receipt) = runs::parse_receipt(message.value.clone())
                && receipt.status == TaskStatus::Completed
            {
                resolved.push(RunMessage::Receipt(receipt));
                continue;
            }
            let execution_id = message
                .execution_id
                .ok_or_else(|| ServerError::Config("this receipt has no execution ID".into()))
                .and_then(|id| {
                    ExecutionId::try_from(id)
                        .map_err(|error| ServerError::Config(error.to_string()))
                })?;
            let key = ResultKey::new(self.id.clone(), run_id.clone(), execution_id);
            let result = self
                .store
                .get(&key)
                .await
                .map_err(|error| ServerError::Worker(error.into()))?
                .ok_or_else(|| ServerError::Config("this receipt has no result".into()))?;
            resolved.push(RunMessage::Result(result));
        }
        if resolved.is_empty() {
            let queued = self
                .queued_runs()
                .await?
                .into_iter()
                .find(|queued| queued.summary.run_id == run_id.as_str());
            return Ok(queued.map(|queued| {
                let run = RunDetail {
                    summary: queued.summary,
                    input: queued.input,
                    tasks: Vec::new(),
                    workflows: Vec::new(),
                    duration_ms: None,
                };
                runs::add_duration(run, now_ms)
            }));
        }
        let run = runs::build_run_detail(self.id.as_str(), run_id.as_str(), &resolved);
        Ok(Some(runs::add_duration(run, now_ms)))
    }
}
