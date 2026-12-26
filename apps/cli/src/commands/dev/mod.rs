mod config;
mod nats;
mod prompt;
mod runtime;
mod sources;
mod state;
mod worker;

use super::{Command, Context, watch};
use crate::{api::Api, style};
use anyhow::{Context as _, Result, anyhow, bail};
use clap::Parser;
use config::Config;
use nats::Nats;
use ratatui::text::{Line, Span};
use runtime::Runtime;
use state::State;
use std::{
    io::{IsTerminal, Write},
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream, lookup_host},
    runtime::Handle,
    signal::unix::{SignalKind, signal},
    sync::oneshot,
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use tresle_server::{Server, ServerError, auth::Role};
use tresle_worker::{ConnectionConfig, ProjectId, StreamMode};
use worker::{Source, Spec, Supervisor};

const KEY_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);
const RUN_LIMIT: usize = 1000;

/// Starts NATS, the tresle server, and a worker on this computer, then shows the runs.
#[derive(Parser)]
#[command(name = "dev")]
pub struct Dev {
    /// Default: the only project of the config.
    project: Option<ProjectId>,
    /// Default: `tresle.dev.toml` in the current folder.
    #[arg(long)]
    config: Option<PathBuf>,
    /// The port of the tresle server. Overrides the port of `listen` in the config.
    #[arg(long)]
    port: Option<u16>,
    /// Runs the TypeScript worker. Default: Bun if version 1.2 or later is installed, else Node.js.
    #[arg(long, value_enum)]
    runtime: Option<Runtime>,
    /// Delete all runs and streams of the project before the start.
    #[arg(long)]
    reset: bool,
}

/// The parts that must stop before the command ends.
#[derive(Default)]
struct Parts {
    nats: Option<Nats>,
    server: Option<(CancellationToken, JoinHandle<Result<(), ServerError>>)>,
    worker: Option<Supervisor>,
}

impl Parts {
    async fn stop(self) {
        if let Some(worker) = self.worker {
            worker.stop().await;
        }
        if let Some((stop, mut server)) = self.server {
            stop.cancel();
            // An open HTTP connection delays the graceful stop.
            if timeout(Duration::from_secs(3), &mut server).await.is_err() {
                server.abort();
            }
        }
        if let Some(nats) = self.nats {
            nats.stop().await;
        }
    }
}

impl Command for Dev {
    async fn run(self, context: &Context) -> Result<ExitCode> {
        let interactive =
            std::io::stdin().is_terminal() && std::io::stdout().is_terminal() && !context.json;
        let Some(path) = self.config_path(interactive)? else {
            return Ok(ExitCode::FAILURE);
        };

        let mut parts = Parts::default();
        let mut stopped = stop_signal()?;
        let result = tokio::select! {
            result = self.serve(&path, interactive, &mut parts) => Some(result),
            _ = &mut stopped => None,
        };
        if parts.nats.is_some() && !screen_is_open() {
            say("Stopping the worker, the server, and NATS.");
        }
        parts.stop().await;
        // The screen draws until the process ends, so the restore comes last.
        if screen_is_open() {
            ratatui::restore();
        }
        match result {
            Some(result) => result.map(|()| ExitCode::SUCCESS),
            None if interactive => Ok(ExitCode::from(130)),
            None => Ok(ExitCode::SUCCESS),
        }
    }
}

/// Resolves on SIGINT, SIGTERM, or SIGHUP.
fn stop_signal() -> Result<std::pin::Pin<Box<dyn Future<Output = ()>>>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut hangup = signal(SignalKind::hangup())?;
    Ok(Box::pin(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
            _ = hangup.recv() => {}
        }
    }))
}

fn screen_is_open() -> bool {
    ratatui::crossterm::terminal::is_raw_mode_enabled().unwrap_or(false)
}

/// Does not panic if stderr is closed, for example after a SIGHUP.
fn say(message: &str) {
    let _ = writeln!(std::io::stderr(), "{message}");
}

/// Runs `work` on its own thread. A thread that blocks on the terminal does not keep the process
/// open, but `spawn_blocking` does.
async fn on_thread<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let (sender, receiver) = oneshot::channel();
    let runtime = Handle::current();
    std::thread::spawn(move || {
        let _guard = runtime.enter();
        let _ = sender.send(work());
    });
    receiver.await.context("the screen stopped")?
}

impl Dev {
    /// `None` if the user does not want a new config file.
    fn config_path(&self, interactive: bool) -> Result<Option<PathBuf>> {
        let folder = std::env::current_dir()?;
        let expected = match &self.config {
            Some(path) => std::path::absolute(path)?,
            None => folder.join(config::FILE_NAME),
        };
        if expected.is_file() {
            return Ok(Some(expected));
        }
        if !interactive {
            bail!("no development config found. Create {}", expected.display());
        }
        let question = "No development config found. Create one?";
        let Some(path) = prompt::edit(question, &expected.to_string_lossy())? else {
            return Ok(None);
        };
        let path = absolute(path.trim())?;
        let folder = path.parent().unwrap_or(&folder);
        let project = self
            .project
            .clone()
            .unwrap_or_else(|| config::project_id_for(folder));
        config::create(&path, &project)?;
        println!("Created {}\n", path.display());
        Ok(Some(path))
    }

    async fn serve(&self, path: &Path, interactive: bool, parts: &mut Parts) -> Result<()> {
        let mut config = Config::read(path)?;
        if let Some(port) = self.port {
            config.set_port(port)?;
        }
        let project = config.take_project(self.project.as_ref())?;
        let root = path.parent().unwrap_or(Path::new("/")).to_owned();
        let port = project.connection.local_port()?;
        let servers = project.connection.servers.clone();
        let state = State::open(&project.id)?;
        let key_path = match &config.signing_key {
            Some(key) => root.join(key),
            None => state.path("server.key"),
        };
        let keys = state::signing_key(&key_path)?;
        let (api_key, _) = keys.mint(Role::Project, Some(project.id.clone()), KEY_TTL)?;

        let development = project.development;
        let source = match development.command {
            Some(command) => Some(Source::Command(command)),
            None if !development.tasks.is_empty() => Some(Source::TypeScript {
                tasks: development.tasks,
                runtime: Runtime::select(self.runtime).await?,
            }),
            None => None,
        };

        nats::check_docker().await?;
        let nats = Nats::new(&project.id);
        nats.remove_old().await?;
        for (address, fix) in [
            (config.listen.as_str(), "use --port"),
            (&format!("localhost:{port}"), "change the port of `servers`"),
        ] {
            if in_use(address).await {
                bail!(
                    "{address} is in use. Stop the program that uses it, or {fix}. Config: {}",
                    path.display()
                );
            }
        }
        let listener = TcpListener::bind(&config.listen)
            .await
            .with_context(|| format!("cannot listen on {}", config.listen))?;
        let url = local_url(listener.local_addr()?);

        if self.reset {
            nats.delete_data().await?;
        }
        if !nats.has_image().await {
            println!("Docker downloads {}.", nats::IMAGE);
        }
        let nats = parts.nats.insert(nats);
        nats.start(port).await?;
        nats.create_streams(&project.id, &servers).await?;
        row("NATS", Line::raw(servers.join(", ")));

        log_to(&state.path("server.log"))?;
        let connection = ConnectionConfig {
            servers: servers.clone(),
            stream_mode: Some(StreamMode::Create),
            ..Default::default()
        };
        let server = Server::builder()
            .signing_key(keys)
            .project_with_nats_store(project.id.clone(), connection)
            .build()
            .await?;
        let stop = CancellationToken::new();
        let task = tokio::spawn(server.serve(listener, stop.clone()));
        parts.server = Some((stop, task));
        row("server", Line::raw(url.clone()));

        let log = state.path("worker.log");
        match source {
            Some(source) => {
                let spec = Spec {
                    source,
                    root,
                    project: project.id.clone(),
                    servers,
                    log: log.clone(),
                };
                let worker = parts.worker.insert(Supervisor::start(spec)?);
                row("worker", worker.started().await.line());
                row("log", Line::raw(log.display().to_string()));
            }
            None => row(
                "worker",
                Line::raw("none. Set `tasks` or `command` in the config to start one"),
            ),
        }

        println!("\nPass the following API key to your client:\n\n  {api_key}\n");

        let Some((_, server)) = &mut parts.server else {
            unreachable!("the server started above");
        };
        let api = Api::new(&url, Some(api_key));
        let status = parts.worker.as_ref().map(|worker| worker.status.clone());
        let screen = async {
            if !interactive {
                println!("Ready. Stop with Ctrl-C.");
                return std::future::pending().await;
            }
            println!("Press Enter to watch the runs, or Ctrl-C to stop.");
            on_thread(move || {
                std::io::stdin().read_line(&mut String::new())?;
                let note: Option<watch::Note> =
                    status.map(|status| Box::new(move || note(&status.borrow(), &log)) as _);
                watch::watch_runs(&api, Duration::from_secs(1), RUN_LIMIT, note)
            })
            .await
        };
        tokio::select! {
            result = screen => result,
            result = server => {
                result??;
                Err(anyhow!("the server stopped"))
            }
        }
    }
}

/// The worker line above the run list.
fn note(status: &worker::Status, log: &Path) -> Line<'static> {
    let mut spans = vec![Span::styled(" worker ", style::dim())];
    spans.extend(status.line().spans);
    spans.push(Span::styled(
        format!("   log {}", log.display()),
        style::dim(),
    ));
    Line::from(spans)
}

fn row(name: &str, value: Line<'static>) {
    let mut spans = vec![Span::styled(format!("  {name:<8}"), style::dim())];
    spans.extend(value.spans);
    style::print(&[Line::from(spans)]);
}

fn absolute(text: &str) -> Result<PathBuf> {
    if let (Some(rest), Some(home)) = (text.strip_prefix("~/"), std::env::var_os("HOME")) {
        return Ok(Path::new(&home).join(rest));
    }
    Ok(std::path::absolute(text)?)
}

/// A listener on `*` does not stop a bind to one address on macOS, so a connection is the test.
async fn in_use(address: &str) -> bool {
    let Ok(addresses) = lookup_host(address).await else {
        return false;
    };
    for address in addresses {
        let connect = TcpStream::connect(address);
        if let Ok(Ok(_)) = timeout(Duration::from_secs(1), connect).await {
            return true;
        }
    }
    false
}

fn local_url(address: SocketAddr) -> String {
    if address.ip().is_unspecified() {
        return format!("http://{}:{}", Ipv4Addr::LOCALHOST, address.port());
    }
    format!("http://{address}")
}

/// Sends the logs of the server to `path`.
fn log_to(path: &Path) -> Result<()> {
    let file =
        std::fs::File::create(path).with_context(|| format!("cannot write {}", path.display()))?;
    tracing_subscriber::fmt()
        .with_target(false)
        .with_ansi(false)
        .with_writer(std::sync::Mutex::new(file))
        .try_init()
        .map_err(|error| anyhow!("cannot start the log: {error}"))
}
