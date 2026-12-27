use super::worker::Status;
use crate::{
    api::{Api, RunStatus, TaskStatus},
    live::{Connection, Live},
    style,
};
use anyhow::{Result, bail};
use ratatui::text::{Line, Span};
use std::collections::HashMap;
use tokio::sync::{
    broadcast::{self, error::RecvError},
    watch,
};
use tresle_server::{FinishedStatus, HistoryEvent, HistoryEventKind, RunEvent, RunUpdate};

/// The width of the name column.
const NAME_WIDTH: usize = 32;
const INDENT: &str = "            ";

/// Prints each run event, each change of the worker status, and each loss of the connection.
/// Returns only with an error.
pub async fn print(
    api: &Api,
    live: &Live,
    mut events: broadcast::Receiver<RunUpdate>,
    mut worker: Option<watch::Receiver<Status>>,
) -> Result<()> {
    let mut connection = live.connection();
    connection.mark_unchanged();
    let mut runs = Runs::default();
    loop {
        tokio::select! {
            biased;
            event = events.recv() => match event {
                Ok(event) => {
                    style::print(&[runs.line(&event)]);
                    print_error(api, &event).await;
                }
                Err(RecvError::Lagged(count)) => warn(format!("{count} events are not shown")),
                Err(RecvError::Closed) => bail!("the event connection stopped"),
            },
            status = changed(&mut worker) => {
                let mut spans = vec![Span::styled(time(&now()), style::dim()), Span::raw("  worker ")];
                spans.extend(status.line().spans);
                style::print(&[Line::from(spans)]);
            }
            changed = connection.changed() => {
                changed?;
                match &*connection.borrow_and_update() {
                    Connection::Lost(reason) => {
                        warn(format!("connection lost, some events can be missing: {reason}"));
                    }
                    Connection::Refused(reason) => bail!("{reason}"),
                    Connection::Open => warn("connected again".into()),
                    Connection::Connecting => {}
                }
            }
        }
    }
}

/// The next status of the worker. Waits forever if there is no worker.
async fn changed(worker: &mut Option<watch::Receiver<Status>>) -> Status {
    if let Some(status) = worker
        && status.changed().await.is_ok()
    {
        return status.borrow_and_update().clone();
    }
    std::future::pending().await
}

fn warn(text: String) {
    style::print(&[Line::from(vec![
        Span::styled(time(&now()), style::dim()),
        Span::styled(format!("  ! {text}"), style::warn()),
    ])]);
}

/// The event of a failed task has no error, so this reads the stored result.
async fn print_error(api: &Api, update: &RunUpdate) {
    let RunEvent::History(HistoryEvent {
        kind: HistoryEventKind::TaskFinished(receipt),
        ..
    }) = &update.event
    else {
        return;
    };
    if receipt.status != FinishedStatus::Failed {
        return;
    }
    let step = receipt.node.step.to_string();
    let text = match api.step(update.run_id.as_str(), &step).await {
        Ok(result) => match result.and_then(|result| result.error) {
            Some(error) => format!("{}: {}", error.name, error.message),
            None => return,
        },
        Err(error) => format!("cannot read the error: {error:#}"),
    };
    let lines: Vec<_> = text
        .lines()
        .map(|line| Line::from(Span::styled(format!("{INDENT}{line}"), style::bad())))
        .collect();
    style::print(&lines);
}

/// The facts of the open runs that the later events do not have.
#[derive(Default)]
struct Runs(HashMap<String, Open>);

#[derive(Default)]
struct Open {
    workflow_id: Option<String>,
    started_at: Option<String>,
    /// The last start of each task, by node ID.
    tasks: HashMap<String, String>,
}

impl Runs {
    fn line(&mut self, update: &RunUpdate) -> Line<'static> {
        let run_id = update.run_id.to_string();
        let open = self.0.entry(run_id.clone()).or_default();
        let (at, icon, name, status, fact) = match &update.event {
            RunEvent::Queued(run) => {
                let status = RunStatus::Queued;
                (
                    run.timestamp.as_str(),
                    style::run_icon(status, None),
                    run.target.id().to_owned(),
                    style::run_status(status),
                    None,
                )
            }
            RunEvent::History(event) => {
                let (icon, status) = icon_and_status(event);
                let (name, fact) = open.name_and_fact(event);
                (event.timestamp(), icon, name, status, fact)
            }
        };
        let line = Line::from(vec![
            Span::styled(time(at), style::dim()),
            Span::raw("  "),
            icon,
            Span::raw(format!(" {name:NAME_WIDTH$}  ")),
            Span::styled(format!("{:<9}", status.content), status.style),
            Span::styled(format!("  {:<9}  ", fact.unwrap_or_default()), style::dim()),
            Span::styled(run_id.clone(), style::id()),
        ]);
        if let RunEvent::History(event) = &update.event
            && event.run_end().is_some()
        {
            self.0.remove(&run_id);
        }
        line
    }
}

impl Open {
    /// The workflow or the task of the event, and its attempt or its duration.
    fn name_and_fact(&mut self, event: &HistoryEvent) -> (String, Option<String>) {
        let took = |started_at: Option<&String>| {
            let started_at = started_at?;
            let ms = style::age_ms(started_at) - style::age_ms(event.timestamp());
            Some(style::duration(ms.max(0) as u64))
        };
        match &event.kind {
            HistoryEventKind::WorkflowStarted {
                workflow_id,
                timestamp,
                ..
            } => {
                self.workflow_id = Some(workflow_id.to_string());
                self.started_at = Some(timestamp.clone());
                (workflow_id.to_string(), None)
            }
            HistoryEventKind::WorkflowCompleted { .. }
            | HistoryEventKind::WorkflowFailed { .. } => {
                let name = self.workflow_id.clone();
                (
                    name.unwrap_or_else(|| "workflow".into()),
                    took(self.started_at.as_ref()),
                )
            }
            HistoryEventKind::TaskStarted {
                node,
                attempt,
                timestamp,
            } => {
                self.start(node);
                self.tasks.insert(node.node_id.clone(), timestamp.clone());
                (task_name(node), again(*attempt))
            }
            HistoryEventKind::TaskRetrying { node, attempt, .. } => {
                (task_name(node), again(*attempt))
            }
            HistoryEventKind::TaskFinished(receipt) => (
                task_name(&receipt.node),
                took(self.tasks.remove(&receipt.node.node_id).as_ref()),
            ),
        }
    }

    /// Finds the workflow of a run that started before the first event.
    fn start(&mut self, node: &tresle_worker::RunTaskNode) {
        if self.workflow_id.is_none() {
            self.workflow_id = node.workflow_path.first().map(ToString::to_string);
        }
    }
}

/// The nested workflows and the task, for example `report › fetch › get-page`.
fn task_name(node: &tresle_worker::RunTaskNode) -> String {
    let mut parts: Vec<&str> = node.workflow_path.iter().map(|id| id.as_str()).collect();
    parts.push(node.task_id.as_str());
    parts.join(" › ")
}

fn again(attempt: u32) -> Option<String> {
    (attempt > 1).then(|| format!("attempt {attempt}"))
}

fn icon_and_status(event: &HistoryEvent) -> (Span<'static>, Span<'static>) {
    let run = |status| (style::run_icon(status, None), style::run_status(status));
    let task = |status| (style::task_icon(status, None), style::task_status(status));
    match &event.kind {
        HistoryEventKind::WorkflowStarted { .. } | HistoryEventKind::TaskStarted { .. } => (
            Span::styled("▸", style::label()),
            Span::styled("started", style::label()),
        ),
        HistoryEventKind::WorkflowCompleted { .. } => run(RunStatus::Completed),
        HistoryEventKind::WorkflowFailed { .. } => run(RunStatus::Failed),
        HistoryEventKind::TaskRetrying { .. } => task(TaskStatus::Retrying),
        HistoryEventKind::TaskFinished(receipt) => task(match receipt.status {
            FinishedStatus::Completed => TaskStatus::Completed,
            FinishedStatus::Failed => TaskStatus::Failed,
        }),
    }
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// `at` (RFC 3339) as `14:02:11` in the local time zone.
fn time(at: &str) -> String {
    let local = style::local_time(at);
    local.get(11..19).unwrap_or(&local).to_owned()
}
