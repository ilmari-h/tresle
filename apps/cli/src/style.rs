use crate::api::{RunStatus, TaskStatus};
use ratatui::{
    style::{Color, Modifier, Style},
    text::{Line, Span},
};
use std::io::{IsTerminal, Write};

/// One animation frame lasts this long, in milliseconds.
pub const FRAME_MS: u64 = 120;

const SPIN: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

/// A worker whose last presence write is older than this is shown as late. Milliseconds.
pub const LATE_AFTER_MS: i64 = 15_000;

pub fn id() -> Style {
    Style::new().add_modifier(Modifier::BOLD)
}
pub fn dim() -> Style {
    Style::new().fg(Color::DarkGray)
}
pub fn label() -> Style {
    Style::new().fg(Color::Blue)
}
pub fn version() -> Style {
    Style::new().fg(Color::Cyan)
}
pub fn good() -> Style {
    Style::new().fg(Color::Green)
}
pub fn bad() -> Style {
    Style::new().fg(Color::Red)
}
pub fn warn() -> Style {
    Style::new().fg(Color::Yellow)
}

pub fn worker_icon(late: bool) -> Span<'static> {
    if late {
        Span::styled("◌", warn())
    } else {
        Span::styled("●", good())
    }
}

pub fn spin(frame: u64) -> Span<'static> {
    Span::styled(SPIN[frame as usize % SPIN.len()], label())
}

/// `frame` animates the running icon. `None` gives a still icon.
pub fn run_icon(status: RunStatus, frame: Option<u64>) -> Span<'static> {
    match status {
        RunStatus::Queued => Span::styled("◷", warn()),
        RunStatus::Running => running(frame),
        RunStatus::Completed => Span::styled("✓", good()),
        RunStatus::Failed => Span::styled("✗", bad()),
    }
}

/// `frame` animates the running icon. `None` gives a still icon.
pub fn task_icon(status: TaskStatus, frame: Option<u64>) -> Span<'static> {
    match status {
        TaskStatus::Running => running(frame),
        TaskStatus::Retrying => Span::styled("↻", warn()),
        TaskStatus::Completed => Span::styled("✓", good()),
        TaskStatus::Failed => Span::styled("✗", bad()),
    }
}

fn running(frame: Option<u64>) -> Span<'static> {
    match frame {
        Some(frame) => spin(frame),
        None => Span::styled("◐", label()),
    }
}

pub fn run_status(status: RunStatus) -> Span<'static> {
    match status {
        RunStatus::Queued => Span::styled("queued", warn()),
        RunStatus::Running => Span::styled("running", label()),
        RunStatus::Completed => Span::styled("completed", good()),
        RunStatus::Failed => Span::styled("failed", bad()),
    }
}

pub fn task_status(status: TaskStatus) -> Span<'static> {
    match status {
        TaskStatus::Running => Span::styled("running", label()),
        TaskStatus::Retrying => Span::styled("retrying", warn()),
        TaskStatus::Completed => Span::styled("completed", good()),
        TaskStatus::Failed => Span::styled("failed", bad()),
    }
}

/// `at` (RFC 3339) in the local time zone, for example `2026-12-08 20:41:03.120`. `at` itself if
/// it is not a valid time.
pub fn local_time(at: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(at)
        .map(|time| {
            time.with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M:%S%.3f")
                .to_string()
        })
        .unwrap_or_else(|_| at.to_owned())
}

/// `320ms`, `4.2s`, `3m 12s`, or `2h 5m`.
pub fn duration(ms: u64) -> String {
    match ms {
        0..1_000 => format!("{ms}ms"),
        1_000..60_000 => format!("{:.1}s", ms as f64 / 1_000.0),
        60_000..3_600_000 => format!("{}m {}s", ms / 60_000, ms % 60_000 / 1_000),
        _ => format!("{}h {}m", ms / 3_600_000, ms % 3_600_000 / 60_000),
    }
}

pub fn now_ms() -> i64 {
    chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now()).timestamp_millis()
}

/// Milliseconds from `at` (RFC 3339) to now. 0 for an invalid time.
pub fn age_ms(at: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(at)
        .map(|at| (now_ms() - at.timestamp_millis()).max(0))
        .unwrap_or(0)
}

/// The tree prefix of an item at depth `depth`. `open[d]` is true when depth `d` has more items
/// after this branch.
pub fn branch(open: &[bool], last: bool) -> Span<'static> {
    let mut prefix = String::from("  ");
    for more in open {
        prefix.push_str(if *more { "│  " } else { "   " });
    }
    prefix.push_str(if last { "└─ " } else { "├─ " });
    Span::styled(prefix, dim())
}

/// Adds tree branches to items in display order. Each item has its depth, starting at 0, and a
/// key that comes back with its line.
pub fn tree<K>(items: Vec<(usize, K, Vec<Span<'static>>)>) -> Vec<(K, Line<'static>)> {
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
        .map(|(index, (depth, key, spans))| {
            let open: Vec<bool> = (0..depth).map(|d| more_at(index, d)).collect();
            let mut line = vec![branch(&open, !more_at(index, depth))];
            line.extend(spans);
            (key, Line::from(line))
        })
        .collect()
}

/// A column of [`table`].
pub struct Column {
    pub name: &'static str,
    /// Align the cells to the right.
    pub right: bool,
}

impl Column {
    pub const fn left(name: &'static str) -> Self {
        Self { name, right: false }
    }

    pub const fn right(name: &'static str) -> Self {
        Self { name, right: true }
    }
}

/// Aligns `rows` in `columns`, with two spaces between two columns. The first line is the
/// header. Each line starts with one space.
pub fn table(columns: &[Column], rows: Vec<Vec<Line<'static>>>) -> Vec<Line<'static>> {
    let widths: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            rows.iter()
                .map(|row| row.get(index).map_or(0, Line::width))
                .chain([column.name.len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    let line = |cells: Vec<Line<'static>>| {
        let mut spans = vec![Span::raw(" ")];
        for (index, (cell, column)) in cells.into_iter().zip(columns).enumerate() {
            if index > 0 {
                spans.push(Span::raw("  "));
            }
            let padding = Span::raw(" ".repeat(widths[index].saturating_sub(cell.width())));
            if column.right {
                spans.push(padding);
                spans.extend(cell.spans);
            } else {
                spans.extend(cell.spans);
                // The last column needs no padding.
                if index + 1 < columns.len() {
                    spans.push(padding);
                }
            }
        }
        Line::from(spans)
    };
    let header = columns
        .iter()
        .map(|column| Line::from(Span::styled(column.name, dim())))
        .collect();
    std::iter::once(line(header))
        .chain(rows.into_iter().map(line))
        .collect()
}

/// Writes `lines` to stdout. Adds colors only when stdout is a terminal and `NO_COLOR` is not set.
pub fn print(lines: &[Line<'_>]) {
    let color = std::io::stdout().is_terminal()
        && std::env::var_os("NO_COLOR").is_none_or(|value| value.is_empty());
    for line in lines {
        let mut text = String::new();
        for span in &line.spans {
            if color {
                text.push_str(&ansi(span.style));
                text.push_str(&span.content);
                text.push_str("\x1b[0m");
            } else {
                text.push_str(&span.content);
            }
        }
        // `println!` panics if stdout is closed.
        let _ = writeln!(std::io::stdout(), "{text}");
    }
}

fn ansi(style: Style) -> String {
    let mut codes = Vec::new();
    if style.add_modifier.contains(Modifier::BOLD) {
        codes.push("1");
    }
    codes.push(match style.fg {
        Some(Color::Red) => "31",
        Some(Color::Green) => "32",
        Some(Color::Yellow) => "33",
        Some(Color::Blue) => "34",
        Some(Color::Cyan) => "36",
        Some(Color::DarkGray) => "90",
        _ => "39",
    });
    format!("\x1b[{}m", codes.join(";"))
}
