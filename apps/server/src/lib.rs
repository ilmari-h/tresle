mod history;
mod http;
mod presence;
mod projects;
mod routes;
mod run_detail;
mod run_list;
mod runs;
mod workers;

use async_nats::jetstream;
use std::{collections::HashMap, sync::Arc};
use tokio::{net::TcpListener, sync::RwLock, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::info;
use tresle_results_store::{
    NatsResultsStore, ProjectId, ResultsStore,
    checkin::{CheckinError, CheckinResponder},
};
use tresle_worker::{ConnectionConfig, WorkerError};

pub use projects::{ProjectListResponse, ProjectView, TaskQueueView, WorkflowVersionsView};
pub use runs::{
    RunDetail, RunListResponse, RunStatus, RunSummary, TaskStatus, TaskView, WorkflowView,
};
pub use workers::{WorkerListResponse, WorkerProjectView, WorkerView};

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error("invalid server configuration: {0}")]
    Config(String),
    #[error("NATS error: {0}")]
    Nats(String),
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

/// The tresle server. It answers the worker check-ins and serves the run API.
pub struct Server {
    projects: Projects,
}

pub(crate) type Projects = Arc<HashMap<ProjectId, Project>>;

pub(crate) struct Project {
    pub client: async_nats::Client,
    pub context: jetstream::Context,
    pub store: Arc<dyn ResultsStore>,
}

/// `None` as the store means the NATS store.
type ProjectSpec = (ProjectId, ConnectionConfig, Option<Arc<dyn ResultsStore>>);

#[derive(Default)]
pub struct ServerBuilder {
    projects: Vec<ProjectSpec>,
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
        for (id, project) in self.projects.iter() {
            responders.push(
                CheckinResponder::subscribe(
                    project.client.clone(),
                    id.clone(),
                    project.store.clone(),
                )
                .await?,
            );
        }
        let mut checkins = JoinSet::new();
        for responder in responders {
            checkins.spawn(responder.run(stop.child_token()));
        }

        let run_list = Arc::new(RwLock::new(None));
        let refresh = tokio::spawn(run_list::refresh(
            self.projects.clone(),
            run_list.clone(),
            stop.child_token(),
        ));

        let router = routes::router(http::AppState {
            projects: self.projects.clone(),
            run_list,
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
        while checkins.join_next().await.is_some() {}
        let _ = refresh.await;
        for project in self.projects.values() {
            let _ = project.client.drain().await;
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

    /// Opens one NATS connection for each project.
    pub async fn build(self) -> Result<Server, ServerError> {
        if self.projects.is_empty() {
            return Err(ServerError::Config("provide at least one project".into()));
        }
        let mut projects = HashMap::new();
        for (id, connection, store) in self.projects {
            if projects.contains_key(&id) {
                return Err(ServerError::Config(format!("duplicate project \"{id}\"")));
            }
            connection
                .validate()
                .map_err(|error| ServerError::Config(format!("project \"{id}\": {error}")))?;
            let client = connection.connect().await?;
            let context = jetstream::new(client.clone());
            let store = store.unwrap_or_else(|| Arc::new(NatsResultsStore::new(context.clone())));
            projects.insert(
                id,
                Project {
                    client,
                    context,
                    store,
                },
            );
        }
        Ok(Server {
            projects: Arc::new(projects),
        })
    }
}
