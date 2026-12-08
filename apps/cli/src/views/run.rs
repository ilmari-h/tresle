use crate::{
    api::{RunDetail, RunStatus, TaskStatus, TaskView},
    style::{self, branch},
};
use ratatui::text::{Line, Span};

/// What one row of the run tree shows.
#[derive(Clone, PartialEq, Eq)]
pub enum Item {
    Run,
    /// Workflow IDs from the root workflow to this nested workflow.
    Workflow(Vec<String>),
    /// The node ID of the task.
    Task(String),
}

pub struct Row {
    pub item: Item,
    pub line: Line<'static>,
}

/// The run, its tree, and its result. `frame` animates the running icons. `None` gives still
/// icons.
pub fn lines(run: &RunDetail, frame: Option<u64>) -> Vec<Line<'static>> {
    let mut lines: Vec<Line<'static>> = rows(run, frame).into_iter().map(|row| row.line).collect();
    lines.extend(result(run));
    lines
}

/// The header of the run, then one row for each nested workflow and each task.
pub fn rows(run: &RunDetail, frame: Option<u64>) -> Vec<Row> {
    let summary = &run.summary;
    let mut facts = vec![
        summary.project_id.clone(),
        summary.workflow_id.clone(),
        format!("{}/{} steps", summary.completed, summary.total),
    ];
    facts.extend(run.duration_ms.map(style::duration));
    let mut rows = vec![Row {
        item: Item::Run,
        line: Line::from(vec![
            Span::raw(" "),
            style::run_icon(summary.status, frame),
            Span::raw(" "),
            Span::styled(summary.run_id.clone(), style::id()),
            Span::raw("  "),
            style::run_status(summary.status),
            Span::styled(format!("  {}", facts.join(" · ")), style::dim()),
        ]),
    }];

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
        items.push((depth, Item::Task(task.node_id.clone()), spans));
    }
    rows.extend(tree(items));
    rows
}

/// The tasks of `path` and of the workflows nested in it, in step order.
pub fn tasks_in<'a>(run: &'a RunDetail, path: &'a [String]) -> impl Iterator<Item = &'a TaskView> {
    run.tasks
        .iter()
        .filter(move |task| task.workflow_path.starts_with(path))
}

/// The completed task whose output the side pane shows for `item`. `None` if that task did not
/// complete.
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
    if run.summary.status == RunStatus::Queued {
        return vec![Line::from(Span::styled(
            "   No worker took the run yet.",
            style::dim(),
        ))];
    }
    if !run.summary.status.is_finished() {
        return Vec::new();
    }
    if run.summary.status == RunStatus::Failed {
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
        return lines;
    }
    let Some(output) = run.tasks.last().and_then(|task| task.output.clone()) else {
        return vec![
            Line::default(),
            Line::from(vec![
                Span::styled(" result", style::good()),
                Span::styled("  loading", style::dim()),
            ]),
        ];
    };
    let text = serde_json::to_string_pretty(&output).unwrap_or_default();
    [
        Line::default(),
        Line::from(Span::styled(" result", style::good())),
    ]
    .into_iter()
    .chain(text.lines().map(|line| Line::raw(format!("   {line}"))))
    .collect()
}

/// Adds tree branches to items in display order. Each item has its depth, starting at 0.
fn tree(items: Vec<(usize, Item, Vec<Span<'static>>)>) -> Vec<Row> {
    let depths: Vec<usize> = items.iter().map(|(depth, ..)| *depth).collect();
    // True if a later item has `depth` before any item that is less deep.
    let more_at = |from: usize, depth: usize| {
        depths[from + 1..]
            .iter()
            .take_while(|d| **d >= depth)
            .any(|d| *d == depth)
    };
    items
        .into_iter()
        .enumerate()
        .map(|(index, (depth, item, spans))| {
            let open: Vec<bool> = (0..depth).map(|d| more_at(index, d)).collect();
            let mut line = vec![branch(&open, !more_at(index, depth))];
            line.extend(spans);
            Row {
                item,
                line: Line::from(line),
            }
        })
        .collect()
}
