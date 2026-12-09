use crate::{
    api::{RunDetail, RunStatus, TaskStatus, TaskView},
    commands::run::{Item, tasks_in},
    style,
    tui::{Copy, Pane},
};
use ratatui::text::{Line, Span};
use serde_json::Value;

/// The side pane for the row `item` of `run`.
pub fn pane(run: &RunDetail, item: &Item, frame: u64) -> Pane {
    match item {
        Item::Run => of_run(run, frame),
        Item::Workflow(path) => of_workflow(run, path, frame),
        Item::Task(node_id) => match run.tasks.iter().find(|task| &task.node_id == node_id) {
            Some(task) => of_task(task, frame),
            None => Pane::default(),
        },
    }
}

fn of_run(run: &RunDetail, frame: u64) -> Pane {
    let summary = &run.summary;
    let mut pane = Pane::new(summary.run_id.clone());
    status(&mut pane, summary.status, frame);
    pane.fact("target", vec![Span::raw(summary.workflow_id.clone())]);
    pane.fact(
        "steps",
        vec![Span::raw(format!(
            "{}/{}",
            summary.completed, summary.total
        ))],
    );
    times(
        &mut pane,
        Some(&summary.started_at),
        summary.finished_at.as_deref(),
        run.duration_ms,
    );
    let input = run
        .input
        .as_ref()
        .or_else(|| run.tasks.first().and_then(|task| task.input.as_ref()));
    pane.json("input", input);
    end(
        &mut pane,
        summary.status,
        run.tasks.last().and_then(|task| task.output.as_ref()),
        run.tasks.iter(),
        frame,
    );
    pane
}

fn of_workflow(run: &RunDetail, path: &[String], frame: u64) -> Pane {
    let mut pane = Pane::new(path.last().cloned().unwrap_or_default());
    let tasks: Vec<&TaskView> = tasks_in(run, path).collect();
    let (Some(first), Some(last)) = (tasks.first(), tasks.last()) else {
        return pane;
    };
    // The workflow is complete when all its tasks completed and the run went on past it.
    let after = run
        .tasks
        .iter()
        .skip_while(|task| task.node_id != last.node_id)
        .nth(1)
        .is_some();
    let workflow_status = if tasks.iter().any(|task| task.status == TaskStatus::Failed) {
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
    let finished_at = workflow_status
        .is_finished()
        .then_some(last.finished_at.as_deref())
        .flatten();
    let duration = first.started_at.as_deref().map(|started| {
        let end = finished_at.map_or(0, style::age_ms);
        (style::age_ms(started) - end).max(0) as u64
    });
    status(&mut pane, workflow_status, frame);
    pane.fact(
        "tasks",
        vec![Span::raw(format!("{completed}/{} done", tasks.len()))],
    );
    times(
        &mut pane,
        first.started_at.as_deref(),
        finished_at,
        duration,
    );
    pane.json("input", first.input.as_ref());
    end(
        &mut pane,
        workflow_status,
        last.output.as_ref(),
        tasks.into_iter(),
        frame,
    );
    pane
}

fn of_task(task: &TaskView, frame: u64) -> Pane {
    let mut pane = Pane::new(task.task_id.clone());
    pane.fact(
        "status",
        vec![
            style::task_icon(task.status, Some(frame)),
            Span::raw(" "),
            style::task_status(task.status),
        ],
    );
    pane.fact("attempt", vec![Span::raw(task.attempt.to_string())]);
    times(
        &mut pane,
        task.started_at.as_deref(),
        task.finished_at.as_deref(),
        task.duration_ms,
    );
    pane.json("input", task.input.as_ref());
    match task.status {
        TaskStatus::Failed => errors(&mut pane, std::iter::once(task)),
        TaskStatus::Completed => output(&mut pane, task.output.as_ref(), frame),
        TaskStatus::Running | TaskStatus::Retrying => {}
    }
    pane
}

fn status(pane: &mut Pane, status: RunStatus, frame: u64) {
    pane.fact(
        "status",
        vec![
            style::run_icon(status, Some(frame)),
            Span::raw(" "),
            style::run_status(status),
        ],
    );
}

/// The output of a completed run or workflow, or the errors of a failed one.
fn end<'a>(
    pane: &mut Pane,
    status: RunStatus,
    output: Option<&Value>,
    tasks: impl Iterator<Item = &'a TaskView>,
    frame: u64,
) {
    match status {
        RunStatus::Completed => self::output(pane, output, frame),
        RunStatus::Failed => errors(pane, tasks),
        RunStatus::Queued | RunStatus::Running => {}
    }
}

/// The output of a completed task, or a loading heading while the screen fetches it.
fn output(pane: &mut Pane, value: Option<&Value>, frame: u64) {
    match value {
        Some(value) => pane.json("output", Some(value)),
        None => pane.loading("output", frame),
    }
}

fn times(
    pane: &mut Pane,
    started_at: Option<&str>,
    finished_at: Option<&str>,
    duration_ms: Option<u64>,
) {
    if let Some(at) = started_at {
        pane.fact(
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
        pane.fact("finished", vec![Span::raw(style::local_time(at))]);
    }
    if let Some(ms) = duration_ms {
        let name = if finished_at.is_some() {
            "took"
        } else {
            "running"
        };
        pane.fact(name, vec![Span::raw(style::duration(ms))]);
    }
}

fn errors<'a>(pane: &mut Pane, tasks: impl Iterator<Item = &'a TaskView>) {
    let failed: Vec<&TaskView> = tasks
        .filter(|task| task.status == TaskStatus::Failed && task.error.is_some())
        .collect();
    if failed.is_empty() {
        return;
    }
    let text = failed
        .iter()
        .filter_map(|task| task.error.as_ref())
        .map(|error| format!("{}: {}", error.name, error.message))
        .collect::<Vec<_>>()
        .join("\n");
    pane.section(
        "error",
        Copy::Text(text),
        vec![Span::styled("error", style::bad())],
    );
    for task in failed {
        if let Some(error) = &task.error {
            pane.line(Line::from(Span::styled(
                format!("{}: {}", error.name, error.message),
                style::bad(),
            )));
            pane.line(Line::from(Span::styled(
                format!("in {} · attempt {}", task.task_id, task.attempt),
                style::dim(),
            )));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn task(fields: Value) -> TaskView {
        let mut task =
            json!({ "nodeId": "r:0", "taskId": "t", "status": "completed", "attempt": 1 });
        task.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        serde_json::from_value(task).unwrap()
    }

    #[test]
    fn a_completed_task_has_its_facts_its_input_and_its_output() {
        let pane = of_task(&task(json!({ "input": { "a": 1 }, "output": [2] })), 0);
        let names: Vec<_> = pane.entries.iter().map(|entry| entry.name).collect();
        assert_eq!(names, ["status", "attempt", "input", "output"]);
        assert!(matches!(&pane.entries[3].copy, Copy::Text(text) if text == "[\n  2\n]"));
    }

    #[test]
    fn a_completed_task_with_no_output_yet_shows_a_loading_output() {
        let pane = of_task(&task(json!({})), 0);
        let output = pane.entries.last().unwrap();
        assert!(matches!(
            (output.name, &output.copy),
            ("output", Copy::Loading)
        ));
    }
}
