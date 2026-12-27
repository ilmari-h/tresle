pub(crate) mod event;
mod payloads;
pub(crate) mod queries;
pub(crate) mod subscription;

pub(crate) use event::{FinishedStatus, HistoryEvent, HistoryEventKind, is_standalone};

use super::{event_stitcher::RunEvent, queued_runs::RunTarget};
use std::collections::{BTreeMap, HashMap, HashSet};
use tresle_worker::{RunId, TaskId, WorkflowId};

#[derive(Debug)]
pub(crate) enum HistoryUpdate {
    /// A new stream replaced `TRESLE_HISTORY`.
    Reset,
    Event {
        run_id: RunId,
        event: Box<HistoryEvent>,
    },
    /// The stream no longer holds the messages before `first_sequence`.
    Expired { first_sequence: u64 },
    /// All stored events are sent. Each later event is live.
    CaughtUp,
}

/// The run events of one project, with no inputs and no outputs.
#[derive(Debug, Default)]
pub(crate) struct ProjectHistory {
    /// The events of each run, oldest first. No run has an empty list.
    runs: HashMap<RunId, Vec<RunEvent>>,
    /// Task, then task version.
    by_task: HashMap<TaskId, BTreeMap<u32, HashSet<RunId>>>,
    by_workflow: HashMap<WorkflowId, HashSet<RunId>>,
}

/// One run in a `ProjectHistory`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Run<'a> {
    pub id: &'a RunId,
    /// Oldest first. Not empty.
    pub events: &'a [RunEvent],
}

impl ProjectHistory {
    /// Adds the newest event of the run.
    pub(crate) fn insert(&mut self, run_id: RunId, event: RunEvent) {
        if let Some((task_id, version)) = task_of(&event) {
            self.by_task
                .entry(task_id.clone())
                .or_default()
                .entry(version)
                .or_default()
                .insert(run_id.clone());
        }
        if let Some(workflow_id) = workflow_of(&event) {
            self.by_workflow
                .entry(workflow_id.clone())
                .or_default()
                .insert(run_id.clone());
        }
        self.runs.entry(run_id).or_default().push(event);
    }

    /// Removes the events that `TRESLE_HISTORY` no longer holds. `first_sequence` is the oldest
    /// event to keep. The queued runs stay.
    pub(crate) fn remove_before(&mut self, first_sequence: u64) {
        let expired: Vec<RunId> = self
            .runs
            .iter()
            .filter(|(_, events)| {
                events
                    .iter()
                    .find_map(history_sequence)
                    .is_some_and(|sequence| sequence < first_sequence)
            })
            .map(|(run_id, _)| run_id.clone())
            .collect();
        for run_id in expired {
            // This also removes `Queued`, so that the run does not look queued again.
            let kept = self
                .remove(&run_id)
                .into_iter()
                .filter(|event| history_sequence(event).is_some_and(|at| at >= first_sequence));
            for event in kept {
                self.insert(run_id.clone(), event);
            }
        }
    }

    fn remove(&mut self, run_id: &RunId) -> Vec<RunEvent> {
        let events = self.runs.remove(run_id).unwrap_or_default();
        for event in &events {
            if let Some((task_id, version)) = task_of(event)
                && let Some(versions) = self.by_task.get_mut(task_id)
            {
                if let Some(runs) = versions.get_mut(&version) {
                    runs.remove(run_id);
                    if runs.is_empty() {
                        versions.remove(&version);
                    }
                }
                if versions.is_empty() {
                    self.by_task.remove(task_id);
                }
            }
            if let Some(workflow_id) = workflow_of(event)
                && let Some(runs) = self.by_workflow.get_mut(workflow_id)
            {
                runs.remove(run_id);
                if runs.is_empty() {
                    self.by_workflow.remove(workflow_id);
                }
            }
        }
        events
    }
}

fn history_sequence(event: &RunEvent) -> Option<u64> {
    match event {
        RunEvent::History(event) => Some(event.sequence),
        RunEvent::Queued(_) => None,
    }
}

/// The task and the version that the event is about.
fn task_of(event: &RunEvent) -> Option<(&TaskId, u32)> {
    match event {
        RunEvent::History(event) => event.node().map(|node| (&node.task_id, node.task_version)),
        RunEvent::Queued(run) => match &run.target {
            RunTarget::Task {
                task_id,
                task_version,
            } => Some((task_id, *task_version)),
            RunTarget::Workflow { .. } => None,
        },
    }
}

/// The workflow that the event starts.
fn workflow_of(event: &RunEvent) -> Option<&WorkflowId> {
    match event {
        RunEvent::History(HistoryEvent {
            kind: HistoryEventKind::WorkflowStarted { workflow_id, .. },
            ..
        }) => Some(workflow_id),
        RunEvent::Queued(run) => match &run.target {
            RunTarget::Workflow { workflow_id } => Some(workflow_id),
            RunTarget::Task { .. } => None,
        },
        RunEvent::History(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TIME: &str = "2026-01-01T00:00:00.000Z";

    fn insert(history: &mut ProjectHistory, sequence: u64, run: &str, kind: HistoryEventKind) {
        let event = RunEvent::History(HistoryEvent { sequence, kind });
        history.insert(RunId::try_from(run).unwrap(), event);
    }

    fn started(task: &str, version: u32) -> HistoryEventKind {
        let node = serde_json::from_value(
            json!({ "nodeId": "n", "step": 0, "taskId": task, "taskVersion": version }),
        )
        .unwrap();
        HistoryEventKind::TaskStarted {
            node,
            attempt: 1,
            timestamp: TIME.into(),
        }
    }

    fn ids<'a>(runs: impl Iterator<Item = Run<'a>>) -> Vec<&'a str> {
        let mut ids: Vec<&str> = runs.map(|run| run.id.as_str()).collect();
        ids.sort();
        ids
    }

    #[test]
    fn the_indexes_follow_the_events_that_expire() {
        let workflow = WorkflowId::try_from("flow").unwrap();
        let (first, second) = (
            TaskId::try_from("first").unwrap(),
            TaskId::try_from("second").unwrap(),
        );
        let mut history = ProjectHistory::default();
        insert(
            &mut history,
            1,
            "a",
            HistoryEventKind::WorkflowStarted {
                workflow_id: workflow.clone(),
                timestamp: TIME.into(),
                parent_node_id: None,
            },
        );
        insert(&mut history, 2, "a", started("first", 1));
        insert(&mut history, 3, "b", started("first", 2));
        insert(&mut history, 4, "a", started("second", 1));

        assert_eq!(ids(history.runs_of_workflow(&workflow)), ["a"]);
        assert_eq!(ids(history.runs_of_task(&first)), ["a", "b"]);
        assert_eq!(ids(history.runs_of_task_version(&first, 2)), ["b"]);

        history.remove_before(3);
        assert_eq!(ids(history.runs_of_workflow(&workflow)), [""; 0]);
        assert_eq!(history.versions_of_task(&first).collect::<Vec<_>>(), [2]);
        assert_eq!(ids(history.runs_of_task(&second)), ["a"]);

        history.remove_before(5);
        assert!(history.runs.is_empty());
        assert!(history.by_task.is_empty());
        assert!(history.by_workflow.is_empty());
    }
}
