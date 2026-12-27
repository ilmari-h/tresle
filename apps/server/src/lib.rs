#![allow(clippy::result_large_err)]

pub mod auth;
mod http;
mod routes;
mod runs;
mod state;
mod websockets;

use state::{ProjectConnection, Projects, State};

use async_nats::jetstream;
use std::{collections::HashMap, sync::Arc};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::info;
use tresle_results_store::{
    NatsResultsStore, ProjectId, ResultsStore,
    checkin::{CheckinError, CheckinResponder},
};
use tresle_worker::{ConnectionConfig, WorkerError};

pub use runs::{
    RunDetail, RunListResponse, RunStatus, RunSummary, TaskStatus, TaskView, WorkflowView,
};
pub use state::{
    event_stitcher::{RunEvent, RunUpdate},
    history::event::{FinishedStatus, HistoryEvent, HistoryEventKind, Receipt},
    queued_runs::{QueuedRun, RunTarget},
    task_registrations::queries::{TaskListResponse, TaskRegistration},
    worker_presence::queries::{WorkerListResponse, WorkerView},
};

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("invalid server configuration: {0}")]
    Config(String),
    #[error("NATS error: {0}")]
    Nats(String),
    #[error("the server still loads the run history")]
    HistoryNotLoaded,
    #[error(transparent)]
    Worker(#[from] WorkerError),
    #[error(transparent)]
    Checkin(#[from] CheckinError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl ServerError {
    pub(crate) fn nats(error: impl std::fmt::Display) -> Self {
        Self::Nats(error.to_string())
    }
}

/// The OpenAPI document of the API, as JSON.
pub fn openapi_json() -> Result<String, ServerError> {
    routes::openapi()
        .to_pretty_json()
        .map_err(|error| ServerError::Config(error.to_string()))
}

/// The tresle server. It answers the worker check-ins and serves the run API.
pub struct Server {
    projects: Projects,
    keys: Arc<auth::Keys>,
}

/// `None` as the store means the NATS store.
type ProjectSpec = (ProjectId, ConnectionConfig, Option<Arc<dyn ResultsStore>>);

#[derive(Default)]
pub struct ServerBuilder {
    projects: Vec<ProjectSpec>,
    keys: Option<auth::Keys>,
    tokens_valid_after: HashMap<ProjectId, u64>,
}

impl Server {
    pub fn builder() -> ServerBuilder {
        ServerBuilder::default()
    }

    /// Serves the HTTP API on `listener` and the check-ins of all projects until `stop` is
    /// cancelled or a check-in subscription fails.
    pub async fn serve(
        self,
        listener: TcpListener,
        stop: CancellationToken,
    ) -> Result<(), ServerError> {
        // Subscribe for all projects before the server reports that it is ready.
        let mut responders = Vec::with_capacity(self.projects.len());
        for project in self.projects.values() {
            responders.push(
                CheckinResponder::subscribe(
                    project.nats_client.clone(),
                    project.id.clone(),
                    project.store.clone(),
                )
                .await?,
            );
        }
        let mut checkins = JoinSet::new();
        for responder in responders {
            checkins.spawn(responder.run(stop.child_token()));
        }

        let live = Arc::new(State::new(self.projects.keys()));
        let mut updates = JoinSet::new();
        for (id, project) in self.projects.iter() {
            let state = live.project(id)?.clone();
            state::spawn_updates(&mut updates, project.clone(), state, &stop);
        }

        let websockets = websockets::WebSockets::new(stop.child_token());
        let router = routes::router(state::AppState {
            projects: self.projects.clone(),
            keys: self.keys.clone(),
            live,
            websockets: websockets.clone(),
        });
        info!(
            "serving check-ins for {} projects, listening on {}",
            self.projects.len(),
            listener.local_addr()?
        );
        let http =
            axum::serve(listener, router).with_graceful_shutdown(stop.clone().cancelled_owned());

        let result = tokio::select! {
            result = http => result.map_err(ServerError::from),
            Some(joined) = checkins.join_next() => match joined {
                Ok(Ok(())) if stop.is_cancelled() => Ok(()),
                Ok(Ok(())) => Err(ServerError::Config("a check-in task stopped early".into())),
                Ok(Err(error)) => Err(error.into()),
                Err(error) => Err(ServerError::Config(format!("a check-in task failed: {error}"))),
            },
        };
        stop.cancel();
        websockets.closed().await;
        while checkins.join_next().await.is_some() {}
        while updates.join_next().await.is_some() {}
        for project in self.projects.values() {
            let _ = project.nats_client.drain().await;
        }
        result
    }
}

impl ServerBuilder {
    /// A project with its own result store.
    pub fn project(
        mut self,
        id: ProjectId,
        connection: ConnectionConfig,
        store: Arc<dyn ResultsStore>,
    ) -> Self {
        self.projects.push((id, connection, Some(store)));
        self
    }

    /// A project that keeps its results in `TRESLE_RESULTS` on its own connection.
    pub fn project_with_nats_store(mut self, id: ProjectId, connection: ConnectionConfig) -> Self {
        self.projects.push((id, connection, None));
        self
    }

    /// The key pair that signs and checks the tokens. Necessary.
    pub fn signing_key(mut self, keys: auth::Keys) -> Self {
        self.keys = Some(keys);
        self
    }

    /// The server rejects the tokens of `project` that were minted before `after`.
    pub fn tokens_valid_after(mut self, project: ProjectId, after: std::time::SystemTime) -> Self {
        let seconds = after
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs());
        self.tokens_valid_after.insert(project, seconds);
        self
    }

    /// Opens one NATS connection for each project.
    pub async fn build(self) -> Result<Server, ServerError> {
        let keys = self
            .keys
            .ok_or_else(|| ServerError::Config("a signing key is necessary".into()))?;
        if self.projects.is_empty() {
            return Err(ServerError::Config("provide at least one project".into()));
        }
        let mut projects: HashMap<ProjectId, ProjectConnection> = HashMap::new();
        for (id, connection, store) in self.projects {
            if projects.contains_key(&id) {
                return Err(ServerError::Config(format!("duplicate project \"{id}\"")));
            }
            connection
                .validate()
                .map_err(|error| ServerError::Config(format!("project \"{id}\": {error}")))?;
            let client = connection.connect().await?;
            let store = store
                .unwrap_or_else(|| Arc::new(NatsResultsStore::new(jetstream::new(client.clone()))));
            let tokens_valid_after = self.tokens_valid_after.get(&id).copied();
            projects.insert(
                id.clone(),
                ProjectConnection::new(id, client, store, tokens_valid_after),
            );
        }
        if let Some(unknown) = self
            .tokens_valid_after
            .keys()
            .find(|id| !projects.contains_key(*id))
        {
            return Err(ServerError::Config(format!(
                "tokens_valid_after names the unknown project \"{unknown}\""
            )));
        }
        Ok(Server {
            projects: Projects::new(projects.into_values()),
            keys: Arc::new(keys),
        })
    }
}
