use crate::{
    Projects, ServerError, history,
    runs::{self, RunSummary},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::warn;

const REFRESH: Duration = Duration::from_secs(10);

/// The last run list that loaded without an error.
pub(crate) type RunList = Arc<RwLock<Option<Arc<Vec<RunSummary>>>>>;

/// All workflow runs of all projects, newest first.
async fn load(projects: &Projects) -> Result<Vec<RunSummary>, ServerError> {
    let mut all = Vec::new();
    for (id, project) in projects.iter() {
        let messages =
            history::read_history(&project.context, format!("tresle.history.{id}.>")).await?;
        all.extend(runs::run_list(messages));
    }
    all.sort_by(|a, b| b.started_at.cmp(&a.started_at));
    Ok(all)
}

/// Returns the cached list. Only before the first refresh does it wait for a load.
pub(crate) async fn current(
    projects: &Projects,
    run_list: &RunList,
) -> Result<Arc<Vec<RunSummary>>, ServerError> {
    if let Some(runs) = run_list.read().await.clone() {
        return Ok(runs);
    }
    let runs = Arc::new(load(projects).await?);
    *run_list.write().await = Some(runs.clone());
    Ok(runs)
}

/// Loads the list now, then again `REFRESH` after each load. A failed load keeps the old list.
pub(crate) async fn refresh(projects: Projects, run_list: RunList, stop: CancellationToken) {
    loop {
        match load(&projects).await {
            Ok(runs) => *run_list.write().await = Some(Arc::new(runs)),
            Err(error) => warn!("run list refresh failed, the old list stays: {error}"),
        }
        tokio::select! {
            _ = stop.cancelled() => return,
            _ = tokio::time::sleep(REFRESH) => {}
        }
    }
}
