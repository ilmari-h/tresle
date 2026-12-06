use crate::{
    api::Project,
    style::{self, branch},
};
use ratatui::text::{Line, Span};

pub fn lines(projects: &[Project]) -> Vec<Line<'static>> {
    if projects.is_empty() {
        return vec![Line::from(Span::styled("  No projects.", style::dim()))];
    }
    let mut lines = Vec::new();
    for (index, project) in projects.iter().enumerate() {
        if index > 0 {
            lines.push(Line::default());
        }
        let workers = match project.workers {
            0 => Span::styled("  no live workers", style::warn()),
            1 => Span::styled("  1 live worker", style::dim()),
            n => Span::styled(format!("  {n} live workers"), style::dim()),
        };
        lines.push(Line::from(vec![
            Span::raw(" "),
            Span::styled(project.project_id.clone(), style::id()),
            workers,
        ]));

        let sections =
            usize::from(!project.tasks.is_empty()) + usize::from(!project.workflows.is_empty());
        let width = project
            .tasks
            .iter()
            .map(|task| task.task_id.len() + format!(" v{}", task.version).len())
            .max()
            .unwrap_or(0);
        if !project.tasks.is_empty() {
            let last_section = sections == 1;
            lines.push(Line::from(vec![
                branch(&[], last_section),
                Span::styled("tasks", style::label()),
            ]));
            for (t, task) in project.tasks.iter().enumerate() {
                let name = format!("{} v{}", task.task_id, task.version);
                let idle = if task.workers == 0 {
                    style::warn()
                } else {
                    style::dim()
                };
                lines.push(Line::from(vec![
                    branch(&[!last_section], t + 1 == project.tasks.len()),
                    Span::raw(task.task_id.clone()),
                    Span::styled(format!(" v{}", task.version), style::version()),
                    Span::raw(" ".repeat(width.saturating_sub(name.len()) + 2)),
                    Span::styled(
                        format!("{} pending · {} running · ", task.pending, task.in_progress),
                        style::dim(),
                    ),
                    Span::styled(
                        match task.workers {
                            1 => "1 worker".to_owned(),
                            n => format!("{n} workers"),
                        },
                        idle,
                    ),
                ]));
            }
        }
        if !project.workflows.is_empty() {
            lines.push(Line::from(vec![
                branch(&[], true),
                Span::styled("workflows", style::label()),
            ]));
            for (w, workflow) in project.workflows.iter().enumerate() {
                let mut spans = vec![
                    branch(&[false], w + 1 == project.workflows.len()),
                    Span::raw(workflow.workflow_id.clone()),
                    Span::raw("  "),
                ];
                for (v, version) in workflow.versions.iter().enumerate() {
                    if v > 0 {
                        spans.push(Span::styled(", ", style::dim()));
                    }
                    spans.push(Span::styled(format!("@{version}"), style::version()));
                }
                lines.push(Line::from(spans));
            }
        }
    }
    lines
}
