use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use tresle_server::{Server, ServerError};
use tresle_worker::{ConnectionConfig, ProjectId};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: String,
    projects: Vec<ProjectConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectConfig {
    id: ProjectId,
    connection: ConnectionConfig,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_target(false).init();
    if let Err(error) = run().await {
        tracing::error!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), ServerError> {
    let path = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("TRESLE_SERVER_CONFIG").ok())
        .ok_or_else(|| {
            ServerError::Config(
                "give the config file path as the first argument or in TRESLE_SERVER_CONFIG".into(),
            )
        })?;
    let text = std::fs::read_to_string(&path)
        .map_err(|error| ServerError::Config(format!("cannot read {path}: {error}")))?;
    let config: Config =
        toml::from_str(&text).map_err(|error| ServerError::Config(format!("{path}: {error}")))?;

    let mut builder = Server::builder();
    for project in config.projects {
        builder = builder.project_with_nats_store(project.id, project.connection);
    }
    let server = builder.build().await?;
    let listener = tokio::net::TcpListener::bind(&config.listen).await?;

    let stop = CancellationToken::new();
    let on_signal = stop.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        on_signal.cancel();
    });
    server.serve(listener, stop).await
}
