use super::{runtime::Runtime, sources};
use crate::style;
use anyhow::{Context, Result};
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use ratatui::text::{Line, Span};
use serde::Deserialize;
use std::{
    path::PathBuf,
    process::Stdio,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::watch,
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use tresle_worker::ProjectId;

/// Starts each status line of packages/worker/src/dev.ts.
const STATUS_PREFIX: &str = "@tresle-dev ";
const DEV_WORKER: &str = r#"import("@tresle/worker/dev").then((dev) => dev.main(), (error) => {
  console.error(error);
  console.log("@tresle-dev " + JSON.stringify({ failed: "cannot load @tresle/worker/dev: " + error.message }));
  process.exit(1);
});"#;
const STOP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    #[serde(skip)]
    Starting,
    #[serde(skip)]
    Running,
    Ready {
        tasks: usize,
        workflows: usize,
    },
    Failed(String),
}

impl Status {
    pub fn line(&self) -> Line<'static> {
        let count = |n: usize, name: &str| format!("{n} {name}{}", if n == 1 { "" } else { "s" });
        match self {
            Self::Starting => Line::from(vec![
                Span::styled("◌", style::warn()),
                Span::raw(" starting"),
            ]),
            Self::Running => Line::from(vec![style::worker_icon(false), Span::raw(" running")]),
            Self::Ready { tasks, workflows } => Line::from(vec![
                style::worker_icon(false),
                Span::raw(format!(
                    " {}, {}",
                    count(*tasks, "task"),
                    count(*workflows, "workflow")
                )),
            ]),
            Self::Failed(error) => {
                let first = error.lines().next().unwrap_or_default();
                Line::from(Span::styled(format!("✗ {first}"), style::bad()))
            }
        }
    }
}

pub enum Source {
    TypeScript {
        /// Files, folders, or glob patterns.
        tasks: Vec<String>,
        runtime: Runtime,
    },
    /// A shell command.
    Command(String),
}

pub struct Spec {
    pub source: Source,
    /// The folder of the config file.
    pub root: PathBuf,
    pub project: ProjectId,
    pub servers: Vec<String>,
    pub log: PathBuf,
}

/// Runs the worker, and starts it again after a change of the source files.
pub struct Supervisor {
    pub status: watch::Receiver<Status>,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Supervisor {
    pub fn start(spec: Spec) -> Result<Self> {
        let log = std::fs::File::create(&spec.log)
            .with_context(|| format!("cannot write {}", spec.log.display()))?;
        let (sender, status) = watch::channel(Status::Starting);
        let stop = CancellationToken::new();
        let output = Output {
            log: Arc::new(Mutex::new(log)),
            status: sender,
        };
        let task = tokio::spawn(supervise(spec, output, stop.clone()));
        Ok(Self { status, stop, task })
    }

    /// The first status that is not [`Status::Starting`].
    pub async fn started(&mut self) -> Status {
        match self.status.wait_for(|s| *s != Status::Starting).await {
            Ok(status) => status.clone(),
            Err(_) => Status::Failed("the worker stopped".into()),
        }
    }

    pub async fn stop(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

#[derive(Clone)]
struct Output {
    log: Arc<Mutex<std::fs::File>>,
    status: watch::Sender<Status>,
}

impl Output {
    fn write(&self, line: &str) {
        use std::io::Write;
        if let Ok(mut log) = self.log.lock() {
            let _ = writeln!(log, "{line}");
        }
    }

    fn fail(&self, error: String) {
        self.write(&error);
        self.status.send_replace(Status::Failed(error));
    }

    /// Copies the lines of `reader` to the log, and takes the status lines.
    async fn copy(self, reader: impl AsyncRead + Unpin) {
        let mut lines = BufReader::new(reader).split(b'\n');
        while let Ok(Some(line)) = lines.next_segment().await {
            let line = String::from_utf8_lossy(&line);
            let status = line
                .strip_prefix(STATUS_PREFIX)
                .and_then(|json| serde_json::from_str(json).ok());
            match status {
                Some(status) => drop(self.status.send_replace(status)),
                None => self.write(&line),
            }
        }
    }
}

async fn supervise(spec: Spec, output: Output, stop: CancellationToken) {
    let watches = matches!(spec.source, Source::TypeScript { .. });
    loop {
        let before = if watches {
            sources::snapshot(&spec.root).await
        } else {
            Default::default()
        };
        let changed = async {
            if watches {
                sources::wait_until_source_files_change(&spec.root, &before).await
            } else {
                std::future::pending().await
            }
        };
        tokio::pin!(changed);
        match Process::start(&spec, &output).await {
            Ok(mut process) => {
                let exited = tokio::select! {
                    _ = stop.cancelled() => None,
                    _ = &mut changed => None,
                    status = process.child.wait() => Some(status),
                };
                let failure = exited.map(|status| match status {
                    Ok(status) => format!("the worker stopped: {status}"),
                    Err(error) => format!("the worker stopped: {error}"),
                });
                process.stop(failure.is_some()).await;
                if let Some(failure) = failure {
                    // A failure that the worker reported itself has more details.
                    if !matches!(*output.status.borrow(), Status::Failed(_)) {
                        output.fail(failure);
                    }
                    tokio::select! {
                        _ = stop.cancelled() => {}
                        _ = &mut changed => {}
                    }
                }
            }
            Err(error) => {
                output.fail(format!("{error:#}"));
                tokio::select! {
                    _ = stop.cancelled() => {}
                    _ = &mut changed => {}
                }
            }
        }
        if stop.is_cancelled() {
            return;
        }
        output.write("--- a source file changed, the worker starts again ---");
        output.status.send_replace(Status::Starting);
    }
}

struct Process {
    child: Child,
    /// The process group of the child.
    group: Pid,
    /// The TypeScript worker stops when this closes.
    _stdin: Option<ChildStdin>,
    copies: Vec<JoinHandle<()>>,
}

impl Process {
    async fn start(spec: &Spec, output: &Output) -> Result<Self> {
        let (mut command, input) = match &spec.source {
            Source::Command(line) => {
                let mut command = Command::new("sh");
                command.args(["-c", line]);
                (command, None)
            }
            Source::TypeScript { tasks, runtime } => {
                let files = sources::get_task_files(&spec.root, tasks)?;
                anyhow::ensure!(!files.is_empty(), "no task files match {tasks:?}");
                let input = serde_json::json!({
                    "project": spec.project,
                    "servers": spec.servers,
                    "files": files,
                });
                (runtime.eval(DEV_WORKER), Some(format!("{input}\n")))
            }
        };
        let mut child = command
            .current_dir(&spec.root)
            .env("NODE_ENV", "development")
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("cannot run {:?}", command.as_std().get_program()))?;
        let group = Pid::from_raw(child.id().context("the worker stopped")? as i32);
        let mut copies = Vec::new();
        if let Some(stdout) = child.stdout.take() {
            copies.push(tokio::spawn(output.clone().copy(stdout)));
        }
        if let Some(stderr) = child.stderr.take() {
            copies.push(tokio::spawn(output.clone().copy(stderr)));
        }
        let mut stdin = child.stdin.take();
        if let (Some(stdin), Some(input)) = (&mut stdin, input) {
            // An error here means that the child stopped. The caller sees its exit.
            let _ = stdin.write_all(input.as_bytes()).await;
        }
        if matches!(spec.source, Source::Command(_)) {
            output.status.send_replace(Status::Running);
        }
        Ok(Self {
            child,
            group,
            _stdin: stdin,
            copies,
        })
    }

    /// Stops all processes of the group. A wrapper such as npx can exit before its child.
    async fn stop(mut self, exited: bool) {
        let start = Instant::now();
        let mut signal = Signal::SIGTERM;
        let _ = killpg(self.group, signal);
        while !exited || start.elapsed() < Duration::from_secs(1) {
            let _ = self.child.try_wait();
            if killpg(self.group, None).is_err() {
                break;
            }
            if signal == Signal::SIGTERM && start.elapsed() > STOP_TIMEOUT {
                signal = Signal::SIGKILL;
                let _ = killpg(self.group, signal);
            }
            if start.elapsed() > STOP_TIMEOUT * 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        if exited {
            let _ = killpg(self.group, Signal::SIGKILL);
        }
        for copy in &mut self.copies {
            let _ = timeout(Duration::from_secs(1), copy).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_status_lines_of_the_worker() {
        let read = |json| serde_json::from_str::<Status>(json).unwrap();
        assert_eq!(
            read(r#"{"ready":{"tasks":2,"workflows":1}}"#),
            Status::Ready {
                tasks: 2,
                workflows: 1
            }
        );
        assert_eq!(read(r#"{"failed":"no"}"#), Status::Failed("no".into()));
    }
}
