use super::run::{Item, tasks_in};
use crate::{
    api::{RunDetail, RunStatus, TaskStatus, TaskView},
    style,
};
use ratatui::text::{Line, Span};
use serde_json::Value;

/// The width of the fact names, in columns.
const NAME_WIDTH: usize = 10;

/// The side pane for one row of the run tree.
#[derive(Default)]
pub struct Detail {
    pub title: String,
    pub lines: Vec<Line<'static>>,
    /// The lines that the user can select: each fact and each section heading, in line order.
    pub entries: Vec<Entry>,
}

pub struct Entry {
    /// The index in `lines`.
    pub line: usize,
    pub name: &'static str,
    pub copy: Copy,
}

/// What the copy key does on an entry.
pub enum Copy {
    /// Nothing: a fact has no copy text.
    None,
    /// The output is not fetched yet.
    Loading,
    Text(String),
}

/// The side pane for the row `item` of `run`.
pub fn detail(run: &RunDetail, item: &Item, frame: u64) -> Detail {
    let mut detail = Detail::default();
    match item {
        Item::Run => {
            detail.title = run.summary.run_id.clone();
            detail.of_run(run, frame);
        }
        Item::Workflow(path) => {
            detail.title = path.last().cloned().unwrap_or_default();
            detail.of_workflow(run, path, frame);
        }
        Item::Task(node_id) => {
            if let Some(task) = run.tasks.iter().find(|task| &task.node_id == node_id) {
                detail.title = task.task_id.clone();
                detail.of_task(task, frame);
            }
        }
    }
    detail
}

impl Detail {
    fn of_run(&mut self, run: &RunDetail, frame: u64) {
        let summary = &run.summary;
        self.fact(
            "status",
            vec![
                style::run_icon(summary.status, Some(frame)),
                Span::raw(" "),
                style::run_status(summary.status),
            ],
        );
        self.fact("target", vec![Span::raw(summary.workflow_id.clone())]);
        self.fact(
            "steps",
            vec![Span::raw(format!(
                "{}/{}",
                summary.completed, summary.total
            ))],
        );
        self.times(
            Some(&summary.started_at),
            summary.finished_at.as_deref(),
            run.duration_ms,
        );
        let input = run
            .input
            .as_ref()
            .or_else(|| run.tasks.first().and_then(|task| task.input.as_ref()));
        self.json("input", input);
        match summary.status {
            RunStatus::Completed => self.output(
                run.tasks.last().and_then(|task| task.output.as_ref()),
                frame,
            ),
            RunStatus::Failed => self.errors(run.tasks.iter()),
            RunStatus::Queued | RunStatus::Running => {}
        }
    }

    fn of_workflow(&mut self, run: &RunDetail, path: &[String], frame: u64) {
        let tasks: Vec<&TaskView> = tasks_in(run, path).collect();
        let (Some(first), Some(last)) = (tasks.first(), tasks.last()) else {
            return;
        };
        // The workflow is complete when all its tasks completed and the run went on past it.
        let after = run
            .tasks
            .iter()
            .skip_while(|task| task.node_id != last.node_id)
            .nth(1)
            .is_some();
        let status = if tasks.iter().any(|task| task.status == TaskStatus::Failed) {
            RunStatus::Failed
        } else if tasks
            .iter()
            .all(|task| task.status == TaskStatus::Completed)
            && (after || run.summary.status.is_finished())
        {
            RunStatus::Completed
        } else {
            RunStatus::Running
        };
        let completed = tasks
            .iter()
            .filter(|task| task.status == TaskStatus::Completed)
            .count();
        let finished_at = status
            .is_finished()
            .then_some(last.finished_at.as_deref())
            .flatten();
        let duration = first.started_at.as_deref().map(|started| {
            let end = finished_at.map_or(0, style::age_ms);
            (style::age_ms(started) - end).max(0) as u64
        });
        self.fact(
            "status",
            vec![
                style::run_icon(status, Some(frame)),
                Span::raw(" "),
                style::run_status(status),
            ],
        );
        self.fact(
            "tasks",
            vec![Span::raw(format!("{completed}/{} done", tasks.len()))],
        );
        self.times(first.started_at.as_deref(), finished_at, duration);
        self.json("input", first.input.as_ref());
        match status {
            RunStatus::Completed => self.output(last.output.as_ref(), frame),
            RunStatus::Failed => self.errors(tasks.into_iter()),
            RunStatus::Queued | RunStatus::Running => {}
        }
    }

    fn of_task(&mut self, task: &TaskView, frame: u64) {
        self.fact(
            "status",
            vec![
                style::task_icon(task.status, Some(frame)),
                Span::raw(" "),
                style::task_status(task.status),
            ],
        );
        self.fact("attempt", vec![Span::raw(task.attempt.to_string())]);
        self.times(
            task.started_at.as_deref(),
            task.finished_at.as_deref(),
            task.duration_ms,
        );
        self.json("input", task.input.as_ref());
        match task.status {
            TaskStatus::Failed if task.error.is_some() => self.errors(std::iter::once(task)),
            TaskStatus::Completed => self.output(task.output.as_ref(), frame),
            _ => {}
        }
    }

    fn times(
        &mut self,
        started_at: Option<&str>,
        finished_at: Option<&str>,
        duration_ms: Option<u64>,
    ) {
        if let Some(at) = started_at {
            self.fact(
                "started",
                vec![
                    Span::raw(style::local_time(at)),
                    Span::styled(
                        format!("  {} ago", style::duration(style::age_ms(at) as u64)),
                        style::dim(),
                    ),
                ],
            );
        }
        if let Some(at) = finished_at {
            self.fact("finished", vec![Span::raw(style::local_time(at))]);
        }
        if let Some(ms) = duration_ms {
            let name = if finished_at.is_some() {
                "took"
            } else {
                "running"
            };
            self.fact(name, vec![Span::raw(style::duration(ms))]);
        }
    }

    fn fact(&mut self, name: &'static str, value: Vec<Span<'static>>) {
        let mut spans = vec![Span::styled(format!("{name:NAME_WIDTH$}"), style::dim())];
        spans.extend(value);
        self.entries.push(Entry {
            line: self.lines.len(),
            name,
            copy: Copy::None,
        });
        self.lines.push(Line::from(spans));
    }

    /// A blank line, then the heading of a section.
    fn heading(&mut self, name: &'static str, text: Option<String>, spans: Vec<Span<'static>>) {
        self.lines.push(Line::default());
        self.entries.push(Entry {
            line: self.lines.len(),
            name,
            copy: text.map_or(Copy::Loading, Copy::Text),
        });
        self.lines.push(Line::from(spans));
    }

    /// The output of a completed task, or a loading line while the CLI fetches it.
    fn output(&mut self, value: Option<&Value>, frame: u64) {
        match value {
            Some(value) => self.json("output", Some(value)),
            None => self.heading(
                "output",
                None,
                vec![
                    Span::styled("output  ", style::label()),
                    style::spin(frame),
                    Span::styled(" loading", style::dim()),
                ],
            ),
        }
    }

    /// A heading, then `value` as pretty JSON. Nothing for `None`.
    fn json(&mut self, name: &'static str, value: Option<&Value>) {
        let Some(value) = value else {
            return;
        };
        let text = serde_json::to_string_pretty(value).unwrap_or_default();
        self.heading(
            name,
            Some(text.clone()),
            vec![Span::styled(name, style::label())],
        );
        self.lines.extend(text.lines().map(json_line));
    }

    fn errors<'a>(&mut self, tasks: impl Iterator<Item = &'a TaskView>) {
        let failed: Vec<&TaskView> = tasks
            .filter(|task| task.status == TaskStatus::Failed && task.error.is_some())
            .collect();
        let text = failed
            .iter()
            .filter_map(|task| task.error.as_ref())
            .map(|error| format!("{}: {}", error.name, error.message))
            .collect::<Vec<_>>()
            .join("\n");
        self.heading(
            "error",
            Some(text),
            vec![Span::styled("error", style::bad())],
        );
        for task in failed {
            if let Some(error) = &task.error {
                self.lines.push(Line::from(Span::styled(
                    format!("{}: {}", error.name, error.message),
                    style::bad(),
                )));
                self.lines.push(Line::from(Span::styled(
                    format!("in {} · attempt {}", task.task_id, task.attempt),
                    style::dim(),
                )));
            }
        }
    }
}

/// Shows the key of a `"key": value` line in a different color.
fn json_line(line: &str) -> Line<'static> {
    let trimmed = line.trim_start();
    let indent = &line[..line.len() - trimmed.len()];
    if trimmed.starts_with('"')
        && let Some(end) = key_end(trimmed)
    {
        return Line::from(vec![
            Span::raw(indent.to_owned()),
            Span::styled(trimmed[..end].to_owned(), style::version()),
            Span::raw(trimmed[end..].to_owned()),
        ]);
    }
    Line::raw(line.to_owned())
}

/// The byte position after the closing quote of a leading JSON key, if a `:` follows it.
fn key_end(text: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, char) in text.char_indices().skip(1) {
        match char {
            '\\' if !escaped => escaped = true,
            '"' if !escaped => {
                return text[index + 1..].starts_with(':').then_some(index + 1);
            }
            _ => escaped = false,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_key_ends_at_its_closing_quote() {
        assert_eq!(key_end(r#""a\"b": 1"#), Some(6));
        assert_eq!(key_end(r#""text","#), None);
    }

    #[test]
    fn a_completed_task_has_an_input_and_an_output_section() {
        let task: TaskView = serde_json::from_value(json!({
            "nodeId": "r:0", "taskId": "t", "status": "completed", "attempt": 1,
            "input": { "a": 1 }, "output": [2]
        }))
        .unwrap();
        let mut detail = Detail::default();
        detail.of_task(&task, 0);
        let entries: Vec<_> = detail
            .entries
            .iter()
            .map(|entry| {
                let copy = match &entry.copy {
                    Copy::Text(text) => Some(text.as_str()),
                    Copy::None | Copy::Loading => None,
                };
                (entry.name, copy)
            })
            .collect();
        assert_eq!(
            entries,
            [
                ("status", None),
                ("attempt", None),
                ("input", Some("{\n  \"a\": 1\n}")),
                ("output", Some("[\n  2\n]"))
            ]
        );
        let heading = &detail.lines[detail.entries[3].line];
        assert_eq!(heading.spans[0].content, "output");
    }

    #[test]
    fn a_loading_output_has_no_copy_text() {
        let task: TaskView = serde_json::from_value(json!({
            "nodeId": "r:0", "taskId": "t", "status": "completed", "attempt": 1
        }))
        .unwrap();
        let mut detail = Detail::default();
        detail.of_task(&task, 0);
        let output = detail.entries.last().unwrap();
        assert!(matches!(
            (output.name, &output.copy),
            ("output", Copy::Loading)
        ));
    }
}
