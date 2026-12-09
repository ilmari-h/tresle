use super::{Cli, Context};
use crate::{
    api::{self, RunDetail, RunStatus, TaskStatus, TaskView},
    style,
    tui::ListRow,
};
use anyhow::Result;
use clap::Parser;
use ratatui::text::{Line, Span};
use serde_json::Value;
use std::process::ExitCode;

/// One run, with its steps and its result.
#[derive(Parser)]
#[command(name = "run")]
pub struct Run {
    run_id: String,
}

impl Cli for Run {
    type Output = (Value, RunDetail);

    async fn load(&self, context: &Context) -> Result<Self::Output> {
        let raw = context.api.raw(&api::run_path(&self.run_id)).await?;
        let run = serde_json::from_value(raw.clone())?;
        Ok((raw, run))
    }

    fn json(&self, (raw, _): &Self::Output) -> Result<Value> {
        Ok(raw.clone())
    }

    fn lines(&self, (_, run): &Self::Output) -> Vec<Line<'static>> {
        lines(run, None)
    }

    fn exit_code(&self, (_, run): &Self::Output) -> ExitCode {
        run.summary.status.exit_code()
    }
}

/// What one row of the run tree shows.
#[derive(Clone, PartialEq, Eq)]
pub enum Item {
    Run,
    /// Workflow IDs from the root workflow to this nested workflow.
    Workflow(Vec<String>),
    /// The node ID of the task.
    Task(String),
}

/// The run, its tree, and its result. `frame` animates the running icons. `None` gives still
/// icons.
pub fn lines(run: &RunDetail, frame: Option<u64>) -> Vec<Line<'static>> {
    let mut lines: Vec<Line<'static>> = rows(run, frame).into_iter().map(|row| row.line).collect();
    lines.extend(result(run));
    lines
}

/// The header of the run, then one row for each nested workflow and each task.
pub fn rows(run: &RunDetail, frame: Option<u64>) -> Vec<ListRow<Item>> {
    let summary = &run.summary;
    let mut facts = vec![
        summary.project_id.clone(),
        summary.workflow_id.clone(),
        format!("{}/{} steps", summary.completed, summary.total),
    ];
    facts.extend(run.duration_ms.map(style::duration));
    let header = Line::from(vec![
        Span::raw(" "),
        style::run_icon(summary.status, frame),
        Span::raw(" "),
        Span::styled(summary.run_id.clone(), style::id()),
        Span::raw("  "),
        style::run_status(summary.status),
        Span::styled(format!("  {}", facts.join(" · ")), style::dim()),
    ]);

    // A nested workflow adds one level. The first task of a nested workflow also shows its name.
    let width = run
        .tasks
        .iter()
        .map(|task| task.task_id.len())
        .max()
        .unwrap_or(0);
    let mut items: Vec<(usize, Item, Vec<Span<'static>>)> = Vec::new();
    let mut path: &[String] = &[];
    for task in &run.tasks {
        let depth = task.workflow_path.len().saturating_sub(1);
        if task.workflow_path.len() > 1 && task.workflow_path != path {
            let name = task.workflow_path.last().cloned().unwrap_or_default();
            items.push((
                depth - 1,
                Item::Workflow(task.workflow_path.clone()),
                vec![Span::styled(name, style::label())],
            ));
        }
        path = &task.workflow_path;
        items.push((
            depth,
            Item::Task(task.node_id.clone()),
            task_spans(task, width, frame),
        ));
    }
    std::iter::once((Item::Run, header))
        .chain(style::tree(items))
        .map(|(key, line)| ListRow { key, line })
        .collect()
}

fn task_spans(task: &TaskView, width: usize, frame: Option<u64>) -> Vec<Span<'static>> {
    let mut spans = vec![
        style::task_icon(task.status, frame),
        Span::raw(" "),
        Span::raw(format!("{:width$}", task.task_id)),
    ];
    let mut facts = Vec::new();
    if task.attempt > 1 {
        facts.push(format!("attempt {}", task.attempt));
    }
    facts.extend(task.duration_ms.map(style::duration));
    if !facts.is_empty() {
        spans.push(Span::styled(
            format!("  {}", facts.join(" · ")),
            style::dim(),
        ));
    }
    if let (TaskStatus::Failed, Some(error)) = (task.status, &task.error) {
        spans.push(Span::styled(
            format!("  {}: {}", error.name, error.message),
            style::bad(),
        ));
    }
    spans
}

/// The tasks of `path` and of the workflows nested in it, in step order.
pub fn tasks_in<'a>(run: &'a RunDetail, path: &'a [String]) -> impl Iterator<Item = &'a TaskView> {
    run.tasks
        .iter()
        .filter(move |task| task.workflow_path.starts_with(path))
}

/// The completed task whose output belongs to `item`: the task itself, or the last task of a
/// workflow or of the run. `None` if that task did not complete.
pub fn output_task<'a>(run: &'a RunDetail, item: &'a Item) -> Option<&'a TaskView> {
    let task = match item {
        Item::Run => run.tasks.last(),
        Item::Workflow(path) => tasks_in(run, path).last(),
        Item::Task(node_id) => run.tasks.iter().find(|task| &task.node_id == node_id),
    };
    task.filter(|task| task.status == TaskStatus::Completed)
}

/// Lines for below the tree: the output of the last task, the errors of the failed tasks, or a
/// note for a queued run. Empty for a running run.
pub fn result(run: &RunDetail) -> Vec<Line<'static>> {
    match run.summary.status {
        RunStatus::Queued => vec![Line::from(Span::styled(
            "   No worker took the run yet.",
            style::dim(),
        ))],
        RunStatus::Running => Vec::new(),
        RunStatus::Failed => {
            let mut lines = vec![
                Line::default(),
                Line::from(Span::styled(" error", style::bad())),
            ];
            for task in run
                .tasks
                .iter()
                .filter(|task| task.status == TaskStatus::Failed)
            {
                if let Some(error) = &task.error {
                    lines.push(Line::from(vec![
                        Span::styled(format!("   {}  ", task.task_id), style::dim()),
                        Span::styled(format!("{}: {}", error.name, error.message), style::bad()),
                    ]));
                }
            }
            lines
        }
        RunStatus::Completed => {
            let Some(output) = run.tasks.last().and_then(|task| task.output.as_ref()) else {
                return vec![
                    Line::default(),
                    Line::from(vec![
                        Span::styled(" result", style::good()),
                        Span::styled("  loading", style::dim()),
                    ]),
                ];
            };
            let text = serde_json::to_string_pretty(output).unwrap_or_default();
            [
                Line::default(),
                Line::from(Span::styled(" result", style::good())),
            ]
            .into_iter()
            .chain(text.lines().map(|line| Line::raw(format!("   {line}"))))
            .collect()
        }
    }
}
