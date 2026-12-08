use crate::{
    api::{RunDetail, RunStatus, TaskStatus},
    style::{self, branch},
};
use ratatui::text::{Line, Span};

/// `frame` animates the running icons. `None` gives still icons.
pub fn lines(run: &RunDetail, frame: Option<u64>) -> Vec<Line<'static>> {
    let summary = &run.summary;
    let mut facts = vec![
        summary.project_id.clone(),
        summary.workflow_id.clone(),
        format!("{}/{} steps", summary.completed, summary.total),
    ];
    facts.extend(run.duration_ms.map(style::duration));
    let mut lines = vec![Line::from(vec![
        Span::raw(" "),
        style::run_icon(summary.status, frame),
        Span::raw(" "),
        Span::styled(summary.run_id.clone(), style::id()),
        Span::raw("  "),
        style::run_status(summary.status),
        Span::styled(format!("  {}", facts.join(" · ")), style::dim()),
    ])];

    // A nested workflow adds one level. The first task of a nested workflow also shows its name.
    let width = run
        .tasks
        .iter()
        .map(|task| task.task_id.len())
        .max()
        .unwrap_or(0);
    let mut items: Vec<(usize, Vec<Span<'static>>)> = Vec::new();
    let mut path: &[String] = &[];
    for task in &run.tasks {
        let depth = task.workflow_path.len().saturating_sub(1);
        if task.workflow_path.len() > 1 && task.workflow_path != path {
            let name = task.workflow_path.last().cloned().unwrap_or_default();
            items.push((depth - 1, vec![Span::styled(name, style::label())]));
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
        items.push((depth, spans));
    }
    lines.extend(tree(items));

    if summary.status == RunStatus::Queued {
        lines.push(Line::from(Span::styled(
            "   No worker took the run yet.",
            style::dim(),
        )));
    }
    if summary.status.is_finished() {
        lines.push(Line::default());
        lines.extend(result(run));
    }
    lines
}

/// The output of the last task, or the errors of the failed tasks.
fn result(run: &RunDetail) -> Vec<Line<'static>> {
    if run.summary.status == RunStatus::Failed {
        let mut lines = vec![Line::from(Span::styled(" error", style::bad()))];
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
    let output = run.tasks.last().and_then(|task| task.output.clone());
    let text = serde_json::to_string_pretty(&output.unwrap_or_default()).unwrap_or_default();
    std::iter::once(Line::from(Span::styled(" result", style::good())))
        .chain(text.lines().map(|line| Line::raw(format!("   {line}"))))
        .collect()
}

/// Adds tree branches to items in display order. Each item has its depth, starting at 0.
fn tree(items: Vec<(usize, Vec<Span<'static>>)>) -> Vec<Line<'static>> {
    let depths: Vec<usize> = items.iter().map(|(depth, _)| *depth).collect();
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
        .map(|(index, (depth, spans))| {
            let open: Vec<bool> = (0..depth).map(|d| more_at(index, d)).collect();
            let mut line = vec![branch(&open, !more_at(index, depth))];
            line.extend(spans);
            Line::from(line)
        })
        .collect()
}
