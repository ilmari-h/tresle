use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use tresle_worker::{ErrorInfo, ProjectId, RunTaskNode, TaskOutcome, TaskResult};

use crate::state::history::{FinishedStatus, HistoryEvent, HistoryEventKind, Run};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    /// No worker started the first task yet.
    Queued,
    Running,
    Completed,
    Failed,
}

/// `Running` and `Retrying` come from task events. The other values come from terminal receipts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskStatus {
    Running,
    Retrying,
    Completed,
    Failed,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    pub node_id: String,
    pub task_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
    /// Workflow IDs from the root workflow to the workflow that holds this task.
    pub workflow_path: Vec<String>,
    pub status: TaskStatus,
    pub attempt: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorInfo>,
    /// Empty until `add_duration`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowView {
    pub id: String,
    pub path: Vec<String>,
    pub status: RunStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    pub project_id: String,
    pub run_id: String,
    pub workflow_id: String,
    pub status: RunStatus,
    pub started_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    pub completed: usize,
    pub failed: usize,
    pub total: usize,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunDetail {
    #[serde(flatten)]
    pub summary: RunSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    pub tasks: Vec<TaskView>,
    pub workflows: Vec<WorkflowView>,
    /// Empty until `add_duration`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunListResponse {
    pub runs: Vec<RunSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// The parts of a run that the server reads for each request. The keys are node IDs.
#[derive(Default)]
pub(crate) struct Payloads {
    pub run_input: Option<Value>,
    pub task_inputs: HashMap<String, Value>,
    pub results: HashMap<String, TaskResult>,
}

/// The place of a run in the run list. A later start comes first.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct RunPosition<'a> {
    started_at: &'a str,
    run_id: &'a str,
}

impl<'a> RunPosition<'a> {
    pub(crate) fn new(started_at: &'a str, run_id: &'a str) -> Self {
        Self { started_at, run_id }
    }

    fn cursor(self) -> String {
        URL_SAFE_NO_PAD.encode(format!("{} {}", self.started_at, self.run_id))
    }
}

/// The `limit` items after `cursor`, and the cursor of the next page. The cursor is `None` on the
/// last page. `listed` has the newest run first.
pub(crate) fn page_of<'a, T>(
    listed: &'a [(RunPosition, T)],
    limit: usize,
    cursor: Option<&str>,
) -> (&'a [(RunPosition<'a>, T)], Option<String>) {
    let cursor = cursor.and_then(decode_cursor);
    let after = cursor.as_deref().and_then(|text| text.split_once(' '));
    let start = after.map_or(0, |(started_at, run_id)| {
        let last = RunPosition::new(started_at, run_id);
        listed.partition_point(|(position, _)| *position >= last)
    });
    let end = start.saturating_add(limit).min(listed.len());
    let page = &listed[start..end];
    let next = page
        .last()
        .filter(|_| end < listed.len())
        .map(|(position, _)| position.cursor());
    (page, next)
}

/// `None` for a bad cursor.
fn decode_cursor(cursor: &str) -> Option<String> {
    URL_SAFE_NO_PAD
        .decode(cursor.trim_end_matches('='))
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
}

/// The start of the run, or the trigger time of a queued run. `None` if both events expired.
pub(crate) fn started_at(run: Run<'_>) -> Option<&str> {
    run.history()
        .find(|event| match &event.kind {
            HistoryEventKind::WorkflowStarted { .. } => true,
            HistoryEventKind::TaskStarted { node, .. } => is_standalone(node),
            _ => false,
        })
        .map(HistoryEvent::timestamp)
        .or_else(|| run.queued().map(|queued| queued.timestamp.as_str()))
}

/// True for a task that a trigger started on its own. Its receipt also ends the run.
fn is_standalone(node: &RunTaskNode) -> bool {
    node.workflow_version.is_none() && node.workflow_path.is_empty()
}

pub(crate) fn summary_of(project_id: &ProjectId, run: Run) -> RunSummary {
    summarize(project_id, run, &tasks_of(run))
}

pub(crate) fn build_run_detail(
    project_id: &ProjectId,
    run: Run,
    mut payloads: Payloads,
) -> RunDetail {
    let mut tasks = tasks_of(run);
    let summary = summarize(project_id, run, &tasks);
    for task in &mut tasks {
        match payloads.results.remove(&task.node_id) {
            Some(result) => {
                task.input = Some(result.input).filter(|input| !input.is_null());
                match result.outcome {
                    TaskOutcome::Completed { output } => task.output = Some(output),
                    TaskOutcome::Failed { error } => task.error = Some(error),
                }
            }
            None => task.input = payloads.task_inputs.remove(&task.node_id),
        }
    }
    let parent_node_id = run.history().find_map(|event| match &event.kind {
        HistoryEventKind::WorkflowStarted { parent_node_id, .. } => parent_node_id.clone(),
        _ => None,
    });
    RunDetail {
        workflows: match summary.status {
            RunStatus::Queued => Vec::new(),
            _ => workflows_of(&summary.workflow_id, parent_node_id, &tasks),
        },
        summary,
        input: payloads.run_input,
        tasks,
        duration_ms: None,
    }
}

/// For a task triggered on its own, `workflow_id` is the task ID.
fn summarize(project_id: &ProjectId, run: Run, tasks: &[TaskView]) -> RunSummary {
    let workflow_id = run.history().find_map(|event| match &event.kind {
        HistoryEventKind::WorkflowStarted { workflow_id, .. } => Some(workflow_id.to_string()),
        _ => None,
    });
    let end = run.history().find_map(|event| {
        let status = match &event.kind {
            HistoryEventKind::WorkflowCompleted { .. } => RunStatus::Completed,
            HistoryEventKind::WorkflowFailed { .. } => RunStatus::Failed,
            HistoryEventKind::TaskFinished(receipt) if is_standalone(&receipt.node) => {
                match receipt.status {
                    FinishedStatus::Completed => RunStatus::Completed,
                    FinishedStatus::Failed => RunStatus::Failed,
                }
            }
            _ => return None,
        };
        Some((status, event.timestamp().to_owned()))
    });
    let first = run.history().next();
    let (status, finished_at) = match end {
        Some((status, finished_at)) => (status, Some(finished_at)),
        None if first.is_none() => (RunStatus::Queued, None),
        None => (RunStatus::Running, None),
    };
    RunSummary {
        project_id: project_id.to_string(),
        run_id: run.id.to_string(),
        workflow_id: workflow_id
            .or_else(|| run.queued().map(|queued| queued.target.id().to_owned()))
            .or_else(|| tasks.first().map(|task| task.task_id.clone()))
            .unwrap_or_else(|| "task".into()),
        status,
        started_at: started_at(run)
            .or_else(|| first.map(HistoryEvent::timestamp))
            .unwrap_or_default()
            .to_owned(),
        finished_at,
        completed: count(tasks, TaskStatus::Completed),
        failed: count(tasks, TaskStatus::Failed),
        total: tasks.len(),
    }
}

fn count(tasks: &[TaskView], wanted: TaskStatus) -> usize {
    tasks.iter().filter(|task| task.status == wanted).count()
}

/// The current state of each task in the run, in step order, with no payloads.
fn tasks_of(run: Run) -> Vec<TaskView> {
    let mut tasks = BTreeMap::<u32, TaskView>::new();
    for event in run.history() {
        let Some(node) = event.node() else {
            continue;
        };
        let task = tasks.entry(node.step).or_insert_with(|| view_of(node));
        // A worker can start a finished task again. The task stays finished.
        if task.finished_at.is_some() {
            continue;
        }
        match &event.kind {
            HistoryEventKind::TaskStarted {
                attempt, timestamp, ..
            } => {
                task.status = TaskStatus::Running;
                task.attempt = *attempt;
                task.started_at = Some(timestamp.clone());
            }
            HistoryEventKind::TaskRetrying { attempt, .. } => {
                task.status = TaskStatus::Retrying;
                task.attempt = *attempt;
            }
            HistoryEventKind::TaskFinished(receipt) => {
                task.status = match receipt.status {
                    FinishedStatus::Completed => TaskStatus::Completed,
                    FinishedStatus::Failed => TaskStatus::Failed,
                };
                task.attempt = receipt.attempt;
                task.finished_at = Some(receipt.timestamp.clone());
            }
            _ => {}
        }
    }
    tasks.into_values().collect()
}

/// The fields that name a task and its place in the graph.
fn view_of(node: &RunTaskNode) -> TaskView {
    TaskView {
        node_id: node.node_id.clone(),
        task_id: node.task_id.to_string(),
        parent_node_id: node.parent_node_id.clone(),
        workflow_path: node.workflow_path.iter().map(ToString::to_string).collect(),
        status: TaskStatus::Running,
        attempt: 0,
        started_at: None,
        finished_at: None,
        input: None,
        output: None,
        error: None,
        duration_ms: None,
    }
}

/// One entry for each workflow in the run, nested workflows included.
/// The status of a workflow comes from the tasks directly in it.
fn workflows_of(
    root: &str,
    parent_node_id: Option<String>,
    tasks: &[TaskView],
) -> Vec<WorkflowView> {
    let mut paths: Vec<Vec<String>> = vec![vec![root.to_owned()]];
    for task in tasks {
        for depth in 1..=task.workflow_path.len() {
            let path = task.workflow_path[..depth].to_vec();
            if !paths.contains(&path) {
                paths.push(path);
            }
        }
    }
    paths
        .into_iter()
        .map(|path| {
            let own: Vec<&TaskView> = tasks
                .iter()
                .filter(|task| task.workflow_path == path)
                .collect();
            WorkflowView {
                id: path.last().cloned().unwrap_or_default(),
                parent_node_id: if path.len() == 1 {
                    parent_node_id.clone()
                } else {
                    None
                },
                path,
                status: status_of(&own),
            }
        })
        .collect()
}

/// Failed if a task failed, completed if all tasks completed, else running.
fn status_of(tasks: &[&TaskView]) -> RunStatus {
    if tasks.iter().any(|task| task.status == TaskStatus::Failed) {
        RunStatus::Failed
    } else if !tasks.is_empty()
        && tasks
            .iter()
            .all(|task| task.status == TaskStatus::Completed)
    {
        RunStatus::Completed
    } else {
        RunStatus::Running
    }
}

/// Adds `duration_ms` to the run and to each started task. `now_ms` is Unix milliseconds.
pub fn add_duration(mut run: RunDetail, now_ms: i64) -> RunDetail {
    run.duration_ms = Some(duration_ms(
        &run.summary.started_at,
        run.summary.finished_at.as_deref(),
        now_ms,
    ));
    for task in &mut run.tasks {
        if let Some(started_at) = &task.started_at {
            task.duration_ms = Some(duration_ms(started_at, task.finished_at.as_deref(), now_ms));
        }
    }
    run
}

pub(crate) fn duration_ms(started_at: &str, finished_at: Option<&str>, now_ms: i64) -> u64 {
    let end = finished_at.and_then(millis).unwrap_or(now_ms);
    let start = millis(started_at).unwrap_or(end);
    end.saturating_sub(start).max(0) as u64
}

fn millis(at: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .map(|time| time.timestamp_millis())
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::event_stitcher::RunEvent;
    use serde_json::json;
    use tresle_worker::RunId;

    fn running() -> RunDetail {
        RunDetail {
            summary: RunSummary {
                project_id: "test".into(),
                run_id: "run-1".into(),
                workflow_id: "example".into(),
                status: RunStatus::Running,
                started_at: "2026-01-01T00:00:00.000Z".into(),
                finished_at: None,
                completed: 0,
                failed: 0,
                total: 1,
            },
            input: None,
            tasks: vec![TaskView {
                node_id: "run-1:0".into(),
                task_id: "example-task".into(),
                parent_node_id: None,
                workflow_path: vec!["example".into()],
                status: TaskStatus::Running,
                attempt: 1,
                started_at: Some("2026-01-01T00:00:00.250Z".into()),
                finished_at: None,
                input: Some(json!({ "value": 1 })),
                output: None,
                error: None,
                duration_ms: None,
            }],
            workflows: vec![WorkflowView {
                id: "example".into(),
                path: vec!["example".into()],
                status: RunStatus::Running,
                parent_node_id: None,
            }],
            duration_ms: None,
        }
    }

    fn at(time: &str) -> i64 {
        millis(time).unwrap()
    }

    #[test]
    fn a_running_task_uses_the_current_time() {
        let status = add_duration(running(), at("2026-01-01T00:00:01.500Z"));
        assert_eq!(status.duration_ms, Some(1_500));
        assert_eq!(status.tasks[0].duration_ms, Some(1_250));
        assert_eq!(status.tasks[0].input, Some(json!({ "value": 1 })));
    }

    #[test]
    fn a_completed_task_uses_the_finish_time() {
        let mut completed = running();
        completed.summary.status = RunStatus::Completed;
        completed.summary.finished_at = Some("2026-01-01T00:00:02.000Z".into());
        completed.tasks[0].status = TaskStatus::Completed;
        completed.tasks[0].finished_at = Some("2026-01-01T00:00:01.750Z".into());

        let status = add_duration(completed, at("2026-01-01T00:01:00.000Z"));
        assert_eq!(status.duration_ms, Some(2_000));
        assert_eq!(status.tasks[0].duration_ms, Some(1_500));
    }

    fn node() -> RunTaskNode {
        serde_json::from_value(json!({
            "nodeId": "run-1:0", "step": 0, "taskId": "example-task", "taskVersion": 1
        }))
        .unwrap()
    }

    /// Subject key (`event` or an execution ID) and payload of each history message.
    fn events(messages: &[(&str, Value)]) -> Vec<RunEvent> {
        messages
            .iter()
            .zip(1..)
            .map(|((key, value), sequence)| {
                let subject = format!("tresle.history.test.run-1.{key}");
                let payload = value.to_string();
                let (_, event) =
                    HistoryEvent::parse(&subject, sequence, payload.as_bytes()).unwrap();
                RunEvent::History(event)
            })
            .collect()
    }

    fn detail(events: &[RunEvent], payloads: Payloads) -> RunDetail {
        let id = RunId::try_from("run-1").unwrap();
        let project = ProjectId::try_from("test").unwrap();
        build_run_detail(&project, Run { id: &id, events }, payloads)
    }

    #[test]
    fn a_directly_triggered_task_is_a_completed_run() {
        let started_at = "2026-01-01T00:00:00.250Z";
        let finished_at = "2026-01-01T00:00:01.750Z";
        let events = events(&[
            (
                "event",
                json!({ "type": "task_started", "node": node(), "attempt": 1, "at": started_at }),
            ),
            (
                "0",
                json!({ "status": "completed", "node": node(), "attempt": 2, "at": finished_at }),
            ),
            (
                "event",
                json!({ "type": "task_started", "node": node(), "attempt": 3, "at": finished_at }),
            ),
        ]);
        let result = TaskResult {
            input: json!({ "value": 1 }),
            outcome: TaskOutcome::Completed {
                output: json!({ "value": 2 }),
            },
            attempt: 2,
            at: finished_at.into(),
            node: Some(node()),
        };
        let payloads = Payloads {
            results: HashMap::from([(node().node_id, result)]),
            ..Default::default()
        };
        let run = add_duration(detail(&events, payloads), now_ms());

        assert_eq!(run.summary.workflow_id, "example-task");
        assert_eq!(run.summary.status, RunStatus::Completed);
        assert_eq!(run.summary.started_at, started_at);
        assert_eq!(run.summary.finished_at.as_deref(), Some(finished_at));
        assert_eq!((run.summary.completed, run.summary.total), (1, 1));
        assert_eq!(run.duration_ms, Some(1_500));
        assert_eq!(run.tasks[0].attempt, 2);
        assert_eq!(run.tasks[0].input, Some(json!({ "value": 1 })));
        assert_eq!(run.tasks[0].output, Some(json!({ "value": 2 })));
    }

    #[test]
    fn a_nested_workflow_gets_its_own_entry_and_status() {
        let step = |step: u32, path: Value| {
            json!({
                "nodeId": format!("run-1:{step}"), "step": step, "taskId": "t",
                "taskVersion": 1, "workflowPath": path
            })
        };
        let events = events(&[
            (
                "event",
                json!({ "type": "workflow_started", "workflowId": "root", "at": "2026-01-01T00:00:00.000Z" }),
            ),
            (
                "0",
                json!({ "status": "completed", "attempt": 1, "node": step(0, json!(["root"])), "at": "2026-01-01T00:00:01.000Z" }),
            ),
            (
                "event",
                json!({ "type": "task_started", "attempt": 1, "node": step(1, json!(["root", "inner"])), "at": "2026-01-01T00:00:02.000Z" }),
            ),
        ]);
        let run = detail(&events, Payloads::default());

        assert_eq!(run.summary.status, RunStatus::Running);
        let statuses: Vec<(&str, RunStatus)> = run
            .workflows
            .iter()
            .map(|workflow| (workflow.id.as_str(), workflow.status))
            .collect();
        assert_eq!(
            statuses,
            [
                ("root", RunStatus::Completed),
                ("inner", RunStatus::Running)
            ]
        );
    }

    #[test]
    fn a_new_run_does_not_move_the_next_page() {
        let mut listed = vec![
            (RunPosition::new("3", "c"), ()),
            (RunPosition::new("2", "b"), ()),
            (RunPosition::new("1", "a"), ()),
        ];
        let (first, cursor) = page_of(&listed, 2, None);
        assert_eq!(first.len(), 2);

        listed.insert(0, (RunPosition::new("4", "d"), ()));
        let (second, last) = page_of(&listed, 2, cursor.as_deref());
        assert_eq!(second, [(RunPosition::new("1", "a"), ())]);
        assert_eq!(last, None);
        assert_eq!(page_of(&listed, 1, Some("bad cursor")).0[0].0.run_id, "d");
    }
}
