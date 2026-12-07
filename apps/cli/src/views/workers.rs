use crate::{
    api::Worker,
    style::{self, branch},
};
use ratatui::text::{Line, Span};

pub fn lines(workers: &[Worker]) -> Vec<Line<'static>> {
    if workers.is_empty() {
        return vec![Line::from(Span::styled("  No live workers.", style::dim()))];
    }
    let mut lines = Vec::new();
    for (index, worker) in workers.iter().enumerate() {
        if index > 0 {
            lines.push(Line::default());
        }
        let late = style::age_ms(&worker.updated_at) > style::LATE_AFTER_MS;
        let mut facts = vec![worker.sdk.clone()];
        facts.extend(worker.host.clone());
        facts.push(format!("pid {}", worker.pid));
        facts.push(format!("up {}", style::duration(worker.uptime_ms)));
        if late {
            facts.push(format!(
                "last seen {} ago",
                style::duration(style::age_ms(&worker.updated_at) as u64)
            ));
        }
        lines.push(Line::from(vec![
            Span::raw(" "),
            style::worker_icon(late),
            Span::raw(" "),
            Span::styled(worker.worker_id.clone(), style::id()),
            Span::styled(format!("  {}", facts.join(" · ")), style::dim()),
        ]));

        let count = worker.tasks.len() + worker.workflows.len();
        let width = worker
            .tasks
            .iter()
            .map(|task| task.task_id.len() + format!(" v{}", task.version).len())
            .chain(
                worker
                    .workflows
                    .iter()
                    .map(|workflow| workflow.workflow_id.len() + workflow.version.len() + 2),
            )
            .max()
            .unwrap_or(0);
        for (t, task) in worker.tasks.iter().enumerate() {
            lines.push(Line::from(vec![
                branch(&[], t + 1 == count),
                Span::raw(task.task_id.clone()),
                Span::styled(format!(" v{}", task.version), style::version()),
                Span::raw(
                    " ".repeat(width - task.task_id.len() - format!(" v{}", task.version).len()),
                ),
                Span::styled(format!("  {} slots", task.concurrency), style::dim()),
            ]));
        }
        for (w, workflow) in worker.workflows.iter().enumerate() {
            lines.push(Line::from(vec![
                branch(&[], worker.tasks.len() + w + 1 == count),
                Span::raw(workflow.workflow_id.clone()),
                Span::styled(format!(" @{}", workflow.version), style::version()),
                Span::raw(
                    " ".repeat(width - workflow.workflow_id.len() - workflow.version.len() - 2),
                ),
                Span::styled("  workflow", style::dim()),
            ]));
        }
    }
    lines
}
