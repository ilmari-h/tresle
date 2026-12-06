use crate::{
    api::{RunStatus, RunSummary},
    style,
};
use ratatui::text::{Line, Span};

pub fn lines(runs: &[RunSummary]) -> Vec<Line<'static>> {
    if runs.is_empty() {
        return vec![Line::from(Span::styled("  No runs.", style::dim()))];
    }
    let width =
        |text: fn(&RunSummary) -> String| runs.iter().map(|run| text(run).len()).max().unwrap_or(0);
    let project_width = width(|run| run.project_id.clone()).max("project".len());
    let run_width = width(|run| run.run_id.clone()).max("run".len());
    let target_width = width(|run| run.workflow_id.clone()).max("workflow or task".len());
    let mut lines = vec![Line::from(Span::styled(
        format!(
            "    {:project_width$}  {:run_width$}  {:target_width$}  steps  duration  started",
            "project", "run", "workflow or task"
        ),
        style::dim(),
    ))];
    for run in runs {
        let duration = match &run.finished_at {
            Some(finished) => style::age_ms(&run.started_at) - style::age_ms(finished),
            None => style::age_ms(&run.started_at),
        };
        let steps = format!("{}/{}", run.completed, run.total);
        lines.push(Line::from(vec![
            Span::raw("  "),
            style::run_icon(run.status, None),
            Span::raw(" "),
            Span::styled(format!("{:project_width$}", run.project_id), style::label()),
            Span::raw("  "),
            Span::styled(format!("{:run_width$}", run.run_id), style::id()),
            Span::raw("  "),
            Span::raw(format!("{:target_width$}", run.workflow_id)),
            Span::raw("  "),
            Span::styled(
                format!("{steps:>5}"),
                if run.status == RunStatus::Failed {
                    style::bad()
                } else {
                    style::dim()
                },
            ),
            Span::styled(
                format!(
                    "  {:>8}  {} ago",
                    style::duration(duration.max(0) as u64),
                    style::duration(style::age_ms(&run.started_at) as u64)
                ),
                style::dim(),
            ),
        ]));
    }
    lines
}
