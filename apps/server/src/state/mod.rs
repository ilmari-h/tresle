pub(crate) mod event_stitcher;
pub(crate) mod history;
pub(crate) mod queued_runs;
pub(crate) mod task_registrations;
mod tokens;
pub(crate) mod worker_presence;

pub(crate) use tokens::{MintError, MintedToken};

use crate::{ServerError, auth::Keys, websockets::WebSockets};
use async_nats::jetstream;
use event_stitcher::{EventStitcher, RunUpdate};
use history::ProjectHistory;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    sync::{RwLock, RwLockReadGuard, broadcast, mpsc, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tresle_results_store::{ProjectId, ResultsStore, RunId};

/// The longest time that a request waits for the stored events.
const LOAD_WAIT: Duration = Duration::from_secs(5);
/// The longest time that a trigger waits until the state has its run.
const TRIGGER_WAIT: Duration = Duration::from_secs(1);
/// The updates that wait for the stitcher, for each subscription.
const SOURCE_BUFFER: usize = 1024;
/// The updates that a slow subscriber can be behind before it loses the oldest one.
const UPDATE_BUFFER: usize = 1024;

/// The state that every route handler gets.
#[derive(Clone)]
pub(crate) struct AppState {
    pub projects: Projects,
    pub keys: Arc<Keys>,
    pub live: Arc<State>,
    pub websockets: WebSockets,
}

impl AppState {
    pub(crate) fn project(&self, id: &ProjectId) -> Result<&ProjectConnection, ServerError> {
        self.projects
            .get(id)
            .map(Arc::as_ref)
            .ok_or_else(|| unknown_project(id))
    }
}

fn unknown_project(id: &ProjectId) -> ServerError {
    ServerError::Config(format!("unknown project \"{id}\""))
}

/// The data that the server keeps up to date from NATS.
pub(crate) struct State {
    projects: HashMap<ProjectId, Arc<ProjectState>>,
}

impl State {
    pub(crate) fn new<'a>(projects: impl IntoIterator<Item = &'a ProjectId>) -> Self {
        Self {
            projects: projects
                .into_iter()
                .map(|id| (id.clone(), Arc::default()))
                .collect(),
        }
    }

    pub(crate) fn project(&self, id: &ProjectId) -> Result<&Arc<ProjectState>, ServerError> {
        self.projects.get(id).ok_or_else(|| unknown_project(id))
    }
}

/// `EventStitcher` writes it.
pub(crate) struct ProjectState {
    history: RwLock<ProjectHistory>,
    /// True after the stitcher got all stored events.
    loaded: watch::Sender<bool>,
    /// Each run event after the stored ones.
    updates: broadcast::Sender<RunUpdate>,
}

impl Default for ProjectState {
    fn default() -> Self {
        Self {
            history: RwLock::default(),
            loaded: watch::Sender::default(),
            updates: broadcast::Sender::new(UPDATE_BUFFER),
        }
    }
}

impl ProjectState {
    /// The history, after the stored events are loaded.
    pub(crate) async fn history(&self) -> Result<RwLockReadGuard<'_, ProjectHistory>, ServerError> {
        let mut loaded = self.loaded.subscribe();
        let ready = tokio::time::timeout(LOAD_WAIT, loaded.wait_for(|loaded| *loaded))
            .await
            .is_ok_and(|result| result.is_ok());
        if !ready {
            return Err(ServerError::HistoryNotLoaded);
        }
        Ok(self.history.read().await)
    }

    /// Gets each live event from now on.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<RunUpdate> {
        self.updates.subscribe()
    }

    /// Waits until the state has the run, but not longer than `TRIGGER_WAIT`.
    pub(crate) async fn wait_for_run(&self, run_id: &RunId) {
        let _ = tokio::time::timeout(TRIGGER_WAIT, async {
            // The stitcher sends no update for a run that it adds before this time.
            if self
                .loaded
                .subscribe()
                .wait_for(|loaded| *loaded)
                .await
                .is_err()
            {
                return;
            }
            let mut updates = self.subscribe();
            while self.history.read().await.run(run_id).is_none() {
                if let Err(broadcast::error::RecvError::Closed) = updates.recv().await {
                    return;
                }
            }
        })
        .await;
    }
}

/// Starts the two subscriptions of the project and the stitcher that combines them.
pub(crate) fn spawn_updates(
    tasks: &mut JoinSet<()>,
    project: Arc<ProjectConnection>,
    state: Arc<ProjectState>,
    stop: &CancellationToken,
) {
    let (history_sender, history) = mpsc::channel(SOURCE_BUFFER);
    let (queue_sender, queue) = mpsc::channel(SOURCE_BUFFER);
    tasks.spawn(EventStitcher::new(state, history, queue).run(stop.child_token()));
    let (queue_project, queue_stop) = (project.clone(), stop.child_token());
    tasks.spawn(async move {
        queued_runs::subscription::run(&queue_project, queue_sender, queue_stop).await;
    });
    let stop = stop.child_token();
    tasks.spawn(async move { history::subscription::run(&project, history_sender, stop).await });
}

pub(crate) struct ProjectConnection {
    pub id: ProjectId,
    pub nats_client: async_nats::Client,
    pub context: jetstream::Context,
    pub store: Arc<dyn ResultsStore>,
    /// Unix seconds. The server rejects a project token minted before this time.
    pub tokens_valid_after: Option<u64>,
}

impl ProjectConnection {
    pub(crate) fn new(
        id: ProjectId,
        nats_client: async_nats::Client,
        store: Arc<dyn ResultsStore>,
        tokens_valid_after: Option<u64>,
    ) -> Self {
        Self {
            id,
            context: jetstream::new(nats_client.clone()),
            nats_client,
            store,
            tokens_valid_after,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Projects(Arc<HashMap<ProjectId, Arc<ProjectConnection>>>);

impl Projects {
    pub(crate) fn new(projects: impl IntoIterator<Item = ProjectConnection>) -> Self {
        Self(Arc::new(
            projects
                .into_iter()
                .map(|project| (project.id.clone(), Arc::new(project)))
                .collect(),
        ))
    }
}

impl std::ops::Deref for Projects {
    type Target = HashMap<ProjectId, Arc<ProjectConnection>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
