use crate::commands::watch::{pane, steps::Steps};
use crate::{
    api::{Api, RunDetail, TaskStatus, TaskView},
    commands::run::{self, Item},
    live::{self, Follow, Live},
    style,
    tui::{ListRow, Pane, Tui},
};
use ratatui::text::Line;
use std::collections::HashMap;

/// How the run screen ends.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Leave {
    /// The screen closes when the run finishes. `q` quits.
    Quit,
    /// The screen stays open after the run finishes. `q` and `h` go back to the caller.
    Back,
}

/// The live view of one run: the run tree, and a side pane with the details of the selected
/// row.
///
/// The live run has no outputs. The screen fetches the output of a step one time:
/// - when the screen opens, for the last step if it completed,
/// - when a step completes,
/// - when the selection stays on a completed row with no output.
pub struct RunView {
    api: Api,
    run_id: String,
    live: Live,
    leave: Leave,
    steps: Steps,
    /// The status of each task in the previous frame. `None` before the first frame with data.
    previous: Option<HashMap<String, TaskStatus>>,
}

impl RunView {
    pub fn new(api: &Api, live: &Live, run_id: &str, leave: Leave) -> Self {
        Self {
            api: api.clone(),
            run_id: run_id.to_owned(),
            live: live.clone(),
            leave,
            steps: Steps::new(api, run_id),
            previous: None,
        }
    }
}

impl Tui for RunView {
    type Data = RunDetail;
    type Key = Item;

    fn title(&self, _run: Option<&RunDetail>) -> String {
        format!("run {}", self.run_id)
    }

    fn follow(&self) -> Follow<RunDetail> {
        let (api, run_id) = (self.api.clone(), self.run_id.clone());
        Follow::start(&self.live, live::Run { api, run_id })
    }

    fn rows(&self, run: &RunDetail, frame: u64) -> Vec<ListRow<Item>> {
        run::rows(run, Some(frame))
    }

    fn done(&self, run: &RunDetail) -> bool {
        self.leave == Leave::Quit && run.summary.status.is_finished()
    }

    fn status(&self, run: &RunDetail) -> Option<String> {
        run.summary
            .status
            .is_finished()
            .then(|| "finished".to_owned())
    }

    fn below(&self, run: &RunDetail) -> Vec<Line<'static>> {
        run::result(run)
    }

    fn pane(&self, run: &RunDetail, item: &Item, frame: u64) -> Option<Pane> {
        Some(pane::pane(run, item, frame))
    }

    fn tick(&mut self, run: &mut RunDetail, selected: Option<&Item>, rested: bool) {
        add_running_durations(run);
        self.steps.receive();
        prefetch(&mut self.steps, &mut self.previous, run);
        self.steps.fill(run);
        if rested
            && let Some(task) = selected.and_then(|item| run::output_task(run, item))
            && task.output.is_none()
        {
            self.steps.fetch(&task.node_id);
        }
    }

    fn back(&self) -> bool {
        self.leave == Leave::Back
    }
}

/// The server gives the durations at the time of the load, so the running ones are older.
fn add_running_durations(run: &mut RunDetail) {
    if !run.summary.status.is_finished() {
        run.duration_ms = Some(run.summary.duration_ms());
    }
    for task in &mut run.tasks {
        if let (Some(started_at), None) = (&task.started_at, &task.finished_at) {
            task.duration_ms = Some(style::age_ms(started_at) as u64);
        }
    }
}

/// Fetches the steps that completed since the previous call. On the first call, fetches the last
/// step if it completed.
fn prefetch(
    steps: &mut Steps,
    previous: &mut Option<HashMap<String, TaskStatus>>,
    run: &RunDetail,
) {
    let completed = |task: &&TaskView| task.status == TaskStatus::Completed;
    match previous {
        None => {
            if let Some(task) = run.tasks.last().filter(completed) {
                steps.fetch(&task.node_id);
            }
        }
        Some(statuses) => {
            for task in run.tasks.iter().filter(completed) {
                if statuses.get(&task.node_id) != Some(&TaskStatus::Completed) {
                    steps.fetch(&task.node_id);
                }
            }
        }
    }
    *previous = Some(
        run.tasks
            .iter()
            .map(|task| (task.node_id.clone(), task.status))
            .collect(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(statuses: &[&str]) -> RunDetail {
        let tasks: Vec<_> = statuses
            .iter()
            .enumerate()
            .map(|(step, status)| {
                json!({
                    "nodeId": format!("r:{step}"), "taskId": "t", "workflowPath": ["w"],
                    "status": status, "attempt": 1
                })
            })
            .collect();
        serde_json::from_value(json!({
            "projectId": "p", "runId": "r", "workflowId": "w", "status": "running",
            "startedAt": "2026-12-08T18:00:00.000Z", "completed": 0, "failed": 0, "total": 0,
            "tasks": tasks
        }))
        .unwrap()
    }

    fn steps() -> Steps {
        Steps::new(&Api::new("http://127.0.0.1:9", None), "r")
    }

    #[tokio::test]
    async fn the_first_call_fetches_only_the_last_completed_step() {
        let mut steps = steps();
        let mut previous = None;
        prefetch(&mut steps, &mut previous, &run(&["completed", "completed"]));
        assert_eq!(steps.requested(), ["r:1"]);

        let mut steps = self::steps();
        let mut previous = None;
        prefetch(&mut steps, &mut previous, &run(&["completed", "running"]));
        assert!(steps.requested().is_empty());
    }

    #[tokio::test]
    async fn a_later_call_fetches_each_step_that_completed_since_the_previous_call() {
        let mut steps = steps();
        let mut previous = None;
        prefetch(&mut steps, &mut previous, &run(&["completed", "retrying"]));
        prefetch(
            &mut steps,
            &mut previous,
            &run(&["completed", "completed", "completed"]),
        );
        assert_eq!(steps.requested(), ["r:1", "r:2"]);
    }
}
