use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use tresle_worker::{ErrorInfo, RunTaskNode, TaskOutcome, TaskResult};

use crate::state::project::history::HistoryMessage;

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

#[derive(Clone, Debug, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub(crate) enum Event {
    TaskStarted {
        node: RunTaskNode,
        attempt: u32,
        at: String,
        #[serde(default)]
        input: Option<Value>,
    },
    TaskRetrying {
        node: RunTaskNode,
        attempt: u32,
        at: String,
    },
    WorkflowStarted {
        workflow_id: String,
        at: String,
        #[serde(default)]
        input: Option<Value>,
        #[serde(default)]
        parent_node_id: Option<String>,
    },
    WorkflowCompleted {
        at: String,
    },
    WorkflowFailed {
        at: String,
    },
}

impl Event {
    fn at(&self) -> &str {
        match self {
            Self::TaskStarted { at, .. }
            | Self::TaskRetrying { at, .. }
            | Self::WorkflowStarted { at, .. }
            | Self::WorkflowCompleted { at }
            | Self::WorkflowFailed { at } => at,
        }
    }
}

/// A terminal receipt in `TRESLE_HISTORY`. It has no input and no output.
#[derive(Debug, Deserialize)]
pub(crate) struct Receipt {
    pub status: TaskStatus,
    #[serde(default)]
    attempt: u32,
    node: Option<RunTaskNode>,
    at: String,
}

pub(crate) enum RunMessage {
    Event(Event),
    Result(TaskResult),
    /// A task result with no input, output, and error.
    Receipt(Receipt),
}

impl RunMessage {
    fn at(&self) -> &str {
        match self {
            Self::Event(event) => event.at(),
            Self::Result(result) => &result.at,
            Self::Receipt(receipt) => &receipt.at,
        }
    }
}

pub(crate) fn is_event(value: &Value) -> bool {
    value.get("type").is_some()
}

pub(crate) fn parse_event(value: Value) -> Option<Event> {
    serde_json::from_value(value).ok()
}

pub(crate) fn parse_receipt(value: Value) -> Option<Receipt> {
    serde_json::from_value(value).ok()
}

/// One summary for each run, newest first. For a task triggered on its own, `workflow_id` is the
/// task ID.
pub(crate) fn run_list(messages: Vec<HistoryMessage>) -> Vec<RunSummary> {
    // All maps use the key `(project, run)`.
    let mut runs = HashMap::<(String, String), RunSummary>::new();
    let mut statuses = HashMap::<(String, String), BTreeMap<String, TaskStatus>>::new();
    let mut standalone = HashSet::<(String, String)>::new();
    let mut standalone_finished = HashMap::<(String, String), String>::new();

    for message in messages {
        let key = (message.project_id.clone(), message.run_id.clone());
        if !is_event(&message.value) {
            if let Ok(Receipt {
                status,
                node: Some(node),
                at,
                ..
            }) = serde_json::from_value(message.value)
            {
                if is_standalone(&node) {
                    standalone_finished.insert(key.clone(), at);
                }
                statuses
                    .entry(key)
                    .or_default()
                    .insert(node.node_id, status);
            }
            continue;
        }
        match parse_event(message.value) {
            Some(Event::WorkflowStarted {
                workflow_id, at, ..
            }) => {
                runs.insert(
                    key,
                    RunSummary {
                        project_id: message.project_id,
                        run_id: message.run_id,
                        workflow_id,
                        status: RunStatus::Running,
                        started_at: at,
                        finished_at: None,
                        completed: 0,
                        failed: 0,
                        total: 0,
                    },
                );
            }
            Some(event @ (Event::WorkflowCompleted { .. } | Event::WorkflowFailed { .. })) => {
                if let Some(summary) = runs.get_mut(&key) {
                    summary.status = match event {
                        Event::WorkflowCompleted { .. } => RunStatus::Completed,
                        _ => RunStatus::Failed,
                    };
                    summary.finished_at = Some(event.at().to_owned());
                }
            }
            // The receipt comes after the task events, so an event does not replace a receipt.
            Some(Event::TaskStarted { node, at, .. }) if is_standalone(&node) => {
                standalone.insert(key.clone());
                runs.entry(key.clone()).or_insert_with(|| RunSummary {
                    project_id: message.project_id,
                    run_id: message.run_id,
                    workflow_id: node.task_id.to_string(),
                    status: RunStatus::Running,
                    started_at: at,
                    finished_at: None,
                    completed: 0,
                    failed: 0,
                    total: 0,
                });
                statuses
                    .entry(key)
                    .or_default()
                    .entry(node.node_id)
                    .or_insert(TaskStatus::Running);
            }
            Some(Event::TaskStarted { node, .. } | Event::TaskRetrying { node, .. }) => {
                statuses
                    .entry(key)
                    .or_default()
                    .entry(node.node_id)
                    .or_insert(TaskStatus::Running);
            }
            None => {}
        }
    }

    let mut list: Vec<RunSummary> = runs
        .into_iter()
        .map(|(key, mut run)| {
            let run_statuses = statuses.remove(&key).unwrap_or_default();
            run.completed = count(run_statuses.values(), TaskStatus::Completed);
            run.failed = count(run_statuses.values(), TaskStatus::Failed);
            run.total = run_statuses.len();
            if let Some(at) = standalone_finished
                .remove(&key)
                .filter(|_| standalone.contains(&key))
            {
                run.status = if run.failed > 0 {
                    RunStatus::Failed
                } else {
                    RunStatus::Completed
                };
                run.finished_at = Some(at);
            }
            run
        })
        .collect();
    list.sort_by(|a, b| b.started_at.cmp(&a.started_at));
    list
}

fn is_standalone(node: &RunTaskNode) -> bool {
    node.workflow_version.is_none() && node.workflow_path.is_empty()
}

fn count<'a>(statuses: impl Iterator<Item = &'a TaskStatus>, wanted: TaskStatus) -> usize {
    statuses.filter(|status| **status == wanted).count()
}

/// `limit` runs from the position in `cursor`. `next_cursor` is `None` on the last page.
pub fn page_of(runs: &[RunSummary], limit: usize, cursor: Option<&str>) -> RunListResponse {
    let offset = cursor.map_or(0, decode_cursor).min(runs.len());
    let page = runs[offset..]
        .iter()
        .take(limit)
        .cloned()
        .collect::<Vec<_>>();
    let next = offset + page.len();
    RunListResponse {
        runs: page,
        next_cursor: (next < runs.len()).then(|| URL_SAFE_NO_PAD.encode(next.to_string())),
    }
}

/// A bad cursor gives position 0.
fn decode_cursor(cursor: &str) -> usize {
    URL_SAFE_NO_PAD
        .decode(cursor.trim_end_matches('='))
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| text.parse().ok())
        .unwrap_or(0)
}

/// Builds the run, its tasks, and its workflows from the messages of one run, oldest first.
/// `messages` must not be empty.
pub(crate) fn build_run_detail(
    project_id: &str,
    run_id: &str,
    messages: &[RunMessage],
) -> RunDetail {
    let tasks = tasks_of(messages);
    let events = messages.iter().filter_map(|message| match message {
        RunMessage::Event(event) => Some(event),
        RunMessage::Result(_) | RunMessage::Receipt(_) => None,
    });
    let mut started = None;
    let mut ended = None;
    for event in events {
        match event {
            Event::WorkflowStarted { .. } if started.is_none() => started = Some(event),
            Event::WorkflowCompleted { .. } | Event::WorkflowFailed { .. } if ended.is_none() => {
                ended = Some(event)
            }
            _ => {}
        }
    }
    let (workflow_id, started_at, input, parent_node_id) = match started {
        Some(Event::WorkflowStarted {
            workflow_id,
            at,
            input,
            parent_node_id,
        }) => (
            Some(workflow_id.clone()),
            Some(at.clone()),
            input.clone(),
            parent_node_id.clone(),
        ),
        _ => (None, None, None, None),
    };

    // A task triggered on its own has no workflow_started event.
    let standalone = if started.is_none() {
        tasks.first()
    } else {
        None
    };
    let workflow_id = workflow_id
        .or_else(|| standalone.map(|task| task.task_id.clone()))
        .unwrap_or_else(|| "task".into());
    let status = match ended {
        Some(Event::WorkflowCompleted { .. }) => RunStatus::Completed,
        Some(_) => RunStatus::Failed,
        None => match standalone.map(|task| task.status) {
            Some(TaskStatus::Completed) => RunStatus::Completed,
            Some(TaskStatus::Failed) => RunStatus::Failed,
            _ => RunStatus::Running,
        },
    };
    let finished_at = match ended {
        Some(event) => Some(event.at().to_owned()),
        None if status != RunStatus::Running => {
            standalone.and_then(|task| task.finished_at.clone())
        }
        None => None,
    };
    let workflows = workflows_of(&workflow_id, parent_node_id, &tasks);
    RunDetail {
        summary: RunSummary {
            project_id: project_id.to_owned(),
            run_id: run_id.to_owned(),
            workflow_id,
            status,
            started_at: started_at.unwrap_or_else(|| messages[0].at().to_owned()),
            finished_at,
            completed: tasks
                .iter()
                .filter(|task| task.status == TaskStatus::Completed)
                .count(),
            failed: tasks
                .iter()
                .filter(|task| task.status == TaskStatus::Failed)
                .count(),
            total: tasks.len(),
        },
        input,
        tasks,
        workflows,
        duration_ms: None,
    }
}

/// The current state of each task in the run, in step order.
fn tasks_of(messages: &[RunMessage]) -> Vec<TaskView> {
    let mut tasks = HashMap::<String, TaskView>::new();
    for message in messages {
        match message {
            RunMessage::Result(result) => {
                if let Some(node) = &result.node {
                    let previous = tasks.remove(&node.node_id);
                    tasks.insert(node.node_id.clone(), after_result(result, node, previous));
                }
            }
            RunMessage::Receipt(Receipt {
                status,
                attempt,
                node: Some(node),
                at,
            }) => {
                let previous = tasks.remove(&node.node_id);
                let view = TaskView {
                    status: *status,
                    attempt: *attempt,
                    started_at: previous.as_ref().and_then(|task| task.started_at.clone()),
                    finished_at: Some(at.clone()),
                    input: previous.and_then(|task| task.input),
                    ..view_of(node)
                };
                tasks.insert(node.node_id.clone(), view);
            }
            RunMessage::Receipt(_) => {}
            RunMessage::Event(Event::TaskStarted {
                node,
                attempt,
                at,
                input,
            }) => {
                let view = TaskView {
                    status: TaskStatus::Running,
                    attempt: *attempt,
                    started_at: Some(at.clone()),
                    input: input.clone(),
                    ..view_of(node)
                };
                tasks.insert(node.node_id.clone(), view);
            }
            RunMessage::Event(Event::TaskRetrying { node, attempt, .. }) => {
                let previous = tasks.remove(&node.node_id);
                let view = TaskView {
                    status: TaskStatus::Retrying,
                    attempt: *attempt,
                    started_at: previous.as_ref().and_then(|task| task.started_at.clone()),
                    input: previous.and_then(|task| task.input),
                    ..view_of(node)
                };
                tasks.insert(node.node_id.clone(), view);
            }
            RunMessage::Event(_) => {}
        }
    }
    let mut tasks: Vec<TaskView> = tasks.into_values().collect();
    tasks.sort_by_key(step_of);
    tasks
}

fn after_result(result: &TaskResult, node: &RunTaskNode, previous: Option<TaskView>) -> TaskView {
    let (status, output, error) = match &result.outcome {
        TaskOutcome::Completed { output } => (TaskStatus::Completed, Some(output.clone()), None),
        TaskOutcome::Failed { error } => (TaskStatus::Failed, None, Some(error.clone())),
    };
    let input = if result.input.is_null() {
        previous.as_ref().and_then(|task| task.input.clone())
    } else {
        Some(result.input.clone())
    };
    TaskView {
        status,
        attempt: result.attempt,
        started_at: previous.and_then(|task| task.started_at),
        finished_at: Some(result.at.clone()),
        input,
        output,
        error,
        ..view_of(node)
    }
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

/// A node ID has the form `<runId>:<step>`.
fn step_of(task: &TaskView) -> u64 {
    task.node_id
        .rsplit(':')
        .next()
        .and_then(|step| step.parse().ok())
        .unwrap_or(u64::MAX)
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
    use serde_json::json;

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

    #[test]
    fn a_directly_triggered_task_is_a_completed_run() {
        let started_at = "2026-01-01T00:00:00.250Z";
        let finished_at = "2026-01-01T00:00:01.750Z";
        let messages = [
            RunMessage::Event(
                parse_event(json!({
                    "eventId": "run-1:0:1:task_started", "runId": "run-1", "type": "task_started",
                    "node": node(), "attempt": 1, "input": { "value": 1 }, "at": started_at
                }))
                .unwrap(),
            ),
            RunMessage::Result(TaskResult {
                input: Value::Null,
                outcome: TaskOutcome::Completed {
                    output: json!({ "value": 2 }),
                },
                attempt: 1,
                at: finished_at.into(),
                node: Some(node()),
            }),
        ];
        let run = add_duration(build_run_detail("test", "run-1", &messages), now_ms());

        assert_eq!(run.summary.workflow_id, "example-task");
        assert_eq!(run.summary.status, RunStatus::Completed);
        assert_eq!(run.summary.started_at, started_at);
        assert_eq!(run.summary.finished_at.as_deref(), Some(finished_at));
        assert_eq!(run.duration_ms, Some(1_500));
        assert_eq!(run.tasks[0].input, Some(json!({ "value": 1 })));
        assert_eq!(run.tasks[0].output, Some(json!({ "value": 2 })));
    }

    #[test]
    fn a_nested_workflow_gets_its_own_entry_and_status() {
        let step = |step: u32, path: Value| {
            serde_json::from_value::<RunTaskNode>(json!({
                "nodeId": format!("run-1:{step}"), "step": step, "taskId": "t",
                "taskVersion": 1, "workflowPath": path
            }))
            .unwrap()
        };
        let completed = |node: RunTaskNode| {
            RunMessage::Result(TaskResult {
                input: json!(1),
                outcome: TaskOutcome::Completed { output: json!(2) },
                attempt: 1,
                at: "2026-01-01T00:00:01.000Z".into(),
                node: Some(node),
            })
        };
        let messages = [
            RunMessage::Event(
                parse_event(json!({
                    "type": "workflow_started", "workflowId": "root", "input": 1,
                    "at": "2026-01-01T00:00:00.000Z"
                }))
                .unwrap(),
            ),
            completed(step(0, json!(["root"]))),
            RunMessage::Event(
                parse_event(json!({
                    "type": "task_started", "node": step(1, json!(["root", "inner"])),
                    "attempt": 1, "input": 2, "at": "2026-01-01T00:00:02.000Z"
                }))
                .unwrap(),
            ),
        ];
        let run = build_run_detail("test", "run-1", &messages);

        assert_eq!(run.summary.status, RunStatus::Running);
        assert_eq!(run.input, Some(json!(1)));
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
    fn the_run_list_counts_the_tasks_of_each_run() {
        let message = |run: &str, execution: Option<&str>, value: Value| HistoryMessage {
            project_id: "test".into(),
            run_id: run.into(),
            execution_id: execution.map(Into::into),
            value,
        };
        let messages = vec![
            message(
                "solo",
                None,
                json!({ "type": "task_started", "node": node(), "attempt": 1, "at": "2025-12-31T00:00:00.000Z" }),
            ),
            message(
                "old",
                None,
                json!({ "type": "workflow_started", "workflowId": "wf", "at": "2026-01-01T00:00:00.000Z" }),
            ),
            message(
                "old",
                Some("0"),
                json!({ "status": "completed", "attempt": 1, "at": "2026-01-01T00:00:01.000Z", "node": node() }),
            ),
            message(
                "old",
                None,
                json!({ "type": "workflow_completed", "at": "2026-01-01T00:00:02.000Z" }),
            ),
            message(
                "new",
                None,
                json!({ "type": "workflow_started", "workflowId": "wf", "at": "2026-01-02T00:00:00.000Z" }),
            ),
            message(
                "new",
                None,
                json!({ "type": "task_started", "node": node(), "attempt": 1, "at": "2026-01-02T00:00:00.000Z" }),
            ),
        ];
        let list = run_list(messages);

        let runs: Vec<(&str, RunStatus, usize, usize)> = list
            .iter()
            .map(|run| (run.run_id.as_str(), run.status, run.completed, run.total))
            .collect();
        assert_eq!(
            runs,
            [
                ("new", RunStatus::Running, 0, 1),
                ("old", RunStatus::Completed, 1, 1),
                ("solo", RunStatus::Running, 0, 1)
            ]
        );
    }

    #[test]
    fn a_page_gives_a_cursor_until_the_last_run() {
        let runs = run_list(
            (0..3)
                .map(|day| HistoryMessage {
                    project_id: "test".into(),
                    run_id: format!("run-{day}"),
                    execution_id: None,
                    value: json!({ "type": "workflow_started", "workflowId": "wf", "at": format!("2026-01-0{}T00:00:00.000Z", day + 1) }),
                })
                .collect(),
        );
        let first = page_of(&runs, 2, None);
        assert_eq!(first.runs.len(), 2);
        let second = page_of(&runs, 2, first.next_cursor.as_deref());
        assert_eq!(second.runs.len(), 1);
        assert_eq!(second.runs[0].run_id, "run-0");
        assert!(second.next_cursor.is_none());
        assert_eq!(
            page_of(&runs, 2, Some("bad cursor")).runs[0].run_id,
            "run-2"
        );
    }

    #[test]
    fn a_receipt_gives_a_completed_task_with_its_input_and_no_output() {
        let messages = [
            RunMessage::Event(
                parse_event(json!({
                    "type": "task_started", "node": node(), "attempt": 1,
                    "at": "2026-01-01T00:00:00.000Z", "input": 5
                }))
                .unwrap(),
            ),
            RunMessage::Receipt(
                parse_receipt(json!({
                    "status": "completed", "node": node(), "attempt": 2,
                    "at": "2026-01-01T00:00:01.000Z"
                }))
                .unwrap(),
            ),
        ];
        let run = build_run_detail("test", "run-1", &messages);
        assert_eq!(run.summary.status, RunStatus::Completed);
        let task = &run.tasks[0];
        assert_eq!(
            (task.status, task.attempt, &task.input, &task.output),
            (TaskStatus::Completed, 2, &Some(json!(5)), &None)
        );
        assert_eq!(task.started_at.as_deref(), Some("2026-01-01T00:00:00.000Z"));
        assert_eq!(
            task.finished_at.as_deref(),
            Some("2026-01-01T00:00:01.000Z")
        );
    }
}
