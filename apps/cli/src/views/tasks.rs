use crate::{api::TaskQueue, style};
use ratatui::text::{Line, Span};

const HEADERS: [&str; 5] = ["TASK", "VERSION", "PENDING", "IN PROGRESS", "WORKERS"];

pub fn lines(tasks: &[TaskQueue]) -> Vec<Line<'static>> {
    if tasks.is_empty() {
        return vec![Line::from(Span::styled("  No tasks.", style::dim()))];
    }
    let rows: Vec<[String; 5]> = tasks
        .iter()
        .map(|task| {
            [
                task.task_id.clone(),
                format!("v{}", task.version),
                task.pending.to_string(),
                task.in_progress.to_string(),
                task.workers.to_string(),
            ]
        })
        .collect();
    let widths: [usize; 5] = std::array::from_fn(|column| {
        rows.iter()
            .map(|row| row[column].chars().count())
            .chain([HEADERS[column].len()])
            .max()
            .unwrap_or(0)
    });
    let cell = |column: usize, text: &str| {
        if column < 2 {
            format!("{text:<width$}", width = widths[column])
        } else {
            format!("{text:>width$}", width = widths[column])
        }
    };

    let mut lines = vec![row(HEADERS
        .iter()
        .enumerate()
        .map(|(column, header)| Span::styled(cell(column, header), style::label())))];
    for (task, texts) in tasks.iter().zip(&rows) {
        let styles = [
            style::id(),
            style::version(),
            style::dim(),
            style::dim(),
            if task.workers == 0 {
                style::warn()
            } else {
                style::dim()
            },
        ];
        lines.push(row(texts.iter().enumerate().map(|(column, text)| {
            Span::styled(cell(column, text), styles[column])
        })));
    }
    lines
}

fn row(cells: impl Iterator<Item = Span<'static>>) -> Line<'static> {
    let mut spans = vec![Span::raw(" ")];
    for (index, cell) in cells.enumerate() {
        if index > 0 {
            spans.push(Span::raw("  "));
        }
        spans.push(cell);
    }
    Line::from(spans)
}
