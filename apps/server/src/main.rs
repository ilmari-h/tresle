use clap::{Parser, Subcommand};
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};
use tokio_util::sync::CancellationToken;
use tresle_server::{
    Server, ServerError,
    auth::{Keys, Role},
};
use tresle_worker::{ConnectionConfig, ProjectId};

/// The tresle server: worker check-ins, the run API, and tokens.
#[derive(Parser)]
#[command(name = "tresle-server", args_conflicts_with_subcommands = true)]
struct Cli {
    /// Serves with this config file. Default: `TRESLE_SERVER_CONFIG`.
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Writes a new Ed25519 signing key.
    Keygen {
        #[arg(long)]
        out: PathBuf,
    },
    /// Prints the OpenAPI document of the API.
    Openapi,
    /// Prints a new admin token, signed with the key of the config file.
    AdminToken {
        #[arg(long, env = "TRESLE_SERVER_CONFIG")]
        config: PathBuf,
        /// For example `30d` or `12h`.
        #[arg(long, default_value = "30d")]
        ttl: humantime::Duration,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    listen: String,
    /// A PKCS#8 PEM Ed25519 private key. A relative path starts at the config file.
    signing_key: PathBuf,
    projects: Vec<ProjectConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectConfig {
    id: ProjectId,
    connection: ConnectionConfig,
    /// RFC 3339. The server rejects a token of this project minted before this time.
    tokens_valid_after: Option<String>,
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_target(false).init();
    if let Err(error) = run(Cli::parse()).await {
        tracing::error!("{error}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), ServerError> {
    match cli.command {
        Some(Command::Keygen { out }) => {
            if out.exists() {
                return Err(ServerError::Config(format!(
                    "{} exists already",
                    out.display()
                )));
            }
            std::fs::write(&out, Keys::generate_pem()?)?;
            restrict(&out)?;
            println!("wrote {}", out.display());
            Ok(())
        }
        Some(Command::Openapi) => {
            println!("{}", tresle_server::openapi_json()?);
            Ok(())
        }
        Some(Command::AdminToken { config, ttl }) => {
            let (config, base) = load(&config)?;
            let keys = read_keys(&base, &config.signing_key)?;
            let (token, _) = keys.mint(Role::Admin, None, Duration::from(ttl))?;
            println!("{token}");
            Ok(())
        }
        None => {
            let path = cli
                .config
                .or_else(|| std::env::var_os("TRESLE_SERVER_CONFIG").map(PathBuf::from))
                .ok_or_else(|| {
                    ServerError::Config(
                        "give the config file path as the first argument or in TRESLE_SERVER_CONFIG"
                            .into(),
                    )
                })?;
            serve(&path).await
        }
    }
}

async fn serve(path: &std::path::Path) -> Result<(), ServerError> {
    let (config, base) = load(path)?;
    let mut builder = Server::builder().signing_key(read_keys(&base, &config.signing_key)?);
    for project in config.projects {
        if let Some(after) = &project.tokens_valid_after {
            let after = chrono::DateTime::parse_from_rfc3339(after).map_err(|error| {
                ServerError::Config(format!(
                    "project \"{}\": invalid tokens_valid_after: {error}",
                    project.id
                ))
            })?;
            builder = builder.tokens_valid_after(project.id.clone(), after.into());
        }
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

/// The config and the directory of the config file.
fn load(path: &std::path::Path) -> Result<(Config, PathBuf), ServerError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| ServerError::Config(format!("cannot read {}: {error}", path.display())))?;
    let config: Config = toml::from_str(&text)
        .map_err(|error| ServerError::Config(format!("{}: {error}", path.display())))?;
    let base = path.parent().map(PathBuf::from).unwrap_or_default();
    Ok((config, base))
}

fn read_keys(base: &std::path::Path, key: &std::path::Path) -> Result<Keys, ServerError> {
    let path = base.join(key);
    let pem = std::fs::read_to_string(&path).map_err(|error| {
        ServerError::Config(format!(
            "cannot read the signing key {}: {error}",
            path.display()
        ))
    })?;
    Keys::from_pem(&pem)
}

#[cfg(unix)]
fn restrict(path: &std::path::Path) -> Result<(), ServerError> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
fn restrict(_path: &std::path::Path) -> Result<(), ServerError> {
    Ok(())
}
