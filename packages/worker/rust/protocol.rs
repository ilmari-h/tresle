use crate::error::WorkerError;
use async_nats::HeaderMap;
use serde::{Deserialize, Serialize};

pub const TASKS_STREAM: &str = "TRESLE_TASKS";
pub const HISTORY_STREAM: &str = "TRESLE_HISTORY";
pub const RESULTS_STREAM: &str = "TRESLE_RESULTS";
pub const PLANS_STREAM: &str = "TRESLE_PLANS";
pub const ADVISORIES_STREAM: &str = "TRESLE_ADVISORIES";
pub const REAPER_CONSUMER: &str = "reaper";

pub const HEADER_RUN_ID: &str = "Tresle-Run-Id";
pub const HEADER_STEP: &str = "Tresle-Step";
pub const HEADER_WORKFLOW_ID: &str = "Tresle-Workflow";
pub const HEADER_WORKFLOW_START: &str = "Tresle-Workflow-Start";

pub fn task_subject(id: &str) -> String {
    format!("tresle.task.{id}")
}
pub fn history_subject(run_id: &str, key: &str) -> String {
    format!("tresle.history.{run_id}.{key}")
}
pub fn result_subject(run_id: &str, execution_id: &str) -> String {
    format!("tresle.result.{run_id}.{execution_id}")
}
pub fn plan_subject(run_id: &str) -> String {
    format!("tresle.plan.{run_id}")
}
pub fn event_subject(run_id: &str, event_id: &str) -> String {
    format!("tresle.history.{run_id}.event.{event_id}")
}
pub fn task_consumer(id: &str) -> String {
    format!("task_{id}")
}

pub fn trigger_headers(run_id: &str, workflow_id: Option<&str>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(HEADER_RUN_ID, run_id);
    if let Some(workflow_id) = workflow_id {
        headers.insert(HEADER_WORKFLOW_ID, workflow_id);
        headers.insert(HEADER_WORKFLOW_START, "true");
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Fixture {
        task_id: String,
        workflow_id: String,
        run_id: String,
        step: u32,
        subjects: std::collections::HashMap<String, String>,
        consumers: std::collections::HashMap<String, String>,
        message_ids: std::collections::HashMap<String, String>,
        headers: std::collections::HashMap<String, String>,
    }

    #[test]
    fn rust_protocol_matches_shared_fixture() {
        let fixture: Fixture =
            serde_json::from_str(include_str!("../../../tests/fixtures/protocol.json")).unwrap();
        assert_eq!(task_subject(&fixture.task_id), fixture.subjects["task"]);
        assert_eq!(
            history_subject(&fixture.run_id, &fixture.step.to_string()),
            fixture.subjects["history"]
        );
        assert_eq!(
            result_subject(&fixture.run_id, &fixture.step.to_string()),
            fixture.subjects["result"]
        );
        assert_eq!(task_consumer(&fixture.task_id), fixture.consumers["task"]);
        assert_eq!(
            format!("{}:{}", fixture.run_id, fixture.step),
            fixture.message_ids["step"]
        );
        let headers = workflow_step_headers(&fixture.run_id, &fixture.workflow_id, fixture.step);
        assert!(headers.get("Tresle-Node").is_none());
        assert!(headers.get("Tresle-Next").is_none());
        for (name, value) in fixture.headers {
            assert_eq!(headers.get(name.as_str()).unwrap().as_str(), value);
        }
    }

    #[test]
    fn workflow_starts_have_an_explicit_marker() {
        let headers = trigger_headers("run-1", Some("workflow-1"));
        assert_eq!(headers.get(HEADER_WORKFLOW_START).unwrap().as_str(), "true");
        assert!(matches!(
            IncomingTaskHeaders::read(Some(&headers)).unwrap(),
            IncomingTaskHeaders::WorkflowStart { .. }
        ));
    }

    #[test]
    fn trigger_headers_do_not_set_task_metadata() {
        let headers = trigger_headers("run-1", None);
        assert_eq!(headers.get(HEADER_RUN_ID).unwrap().as_str(), "run-1");
        assert!(headers.get(HEADER_STEP).is_none());
    }

    #[test]
    fn standalone_headers_cannot_define_the_step() {
        let mut headers = trigger_headers("run-1", None);
        headers.insert(HEADER_STEP, "9");

        assert!(matches!(
            IncomingTaskHeaders::read(Some(&headers)).unwrap(),
            IncomingTaskHeaders::Standalone { run_id } if run_id == "run-1"
        ));
    }

    #[test]
    fn workflow_continuations_cannot_use_step_zero() {
        let headers = workflow_step_headers("run-1", "workflow-1", 0);
        assert!(IncomingTaskHeaders::read(Some(&headers)).is_err());
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunTaskNode {
    pub node_id: String,
    pub step: u32,
    pub task_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_workflow_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workflow_path: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
}

#[derive(Clone, Debug)]
pub enum IncomingTaskHeaders {
    // A standalone task execution
    Standalone {
        run_id: String,
    },

    // A run plan is created when this is processed
    WorkflowStart {
        run_id: String,
        workflow_id: String,
    },

    // Relies on an existing run plan existing, and previous step being completed
    WorkflowStep {
        run_id: String,
        workflow_id: String,
        step: u32,
    },
}

impl IncomingTaskHeaders {
    pub fn read(headers: Option<&HeaderMap>) -> Result<Self, WorkerError> {
        let run_id = header(headers, HEADER_RUN_ID)
            .ok_or_else(|| WorkerError::protocol("message has no valid Tresle-Run-Id header"))?;
        let workflow_id = header(headers, HEADER_WORKFLOW_ID).filter(|value| !value.is_empty());
        let workflow_start = header(headers, HEADER_WORKFLOW_START).as_deref() == Some("true");
        match (workflow_id, workflow_start) {
            (None, false) => Ok(Self::Standalone { run_id }),
            (None, true) => Err(WorkerError::protocol("a workflow start has no workflow id")),
            (Some(workflow_id), true) => Ok(Self::WorkflowStart {
                run_id,
                workflow_id,
            }),
            (Some(workflow_id), false) => {
                let step = header(headers, HEADER_STEP)
                    .ok_or_else(|| WorkerError::protocol("a workflow task has no step"))?
                    .parse::<u32>()
                    .map_err(|_| WorkerError::protocol("a workflow task has an invalid step"))?;
                if step == 0 {
                    return Err(WorkerError::protocol(
                        "a workflow continuation cannot use step zero",
                    ));
                }
                Ok(Self::WorkflowStep {
                    run_id,
                    workflow_id,
                    step,
                })
            }
        }
    }
}

pub fn workflow_step_headers(run_id: &str, workflow_id: &str, step: u32) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(HEADER_RUN_ID, run_id);
    headers.insert(HEADER_STEP, step.to_string().as_str());
    headers.insert(HEADER_WORKFLOW_ID, workflow_id);
    headers
}

fn header(headers: Option<&HeaderMap>, name: &str) -> Option<String> {
    headers?.get(name).map(ToString::to_string)
}

pub fn assert_valid_id(kind: &str, id: &str) -> Result<(), WorkerError> {
    let mut chars = id.chars();
    let valid_first = chars.next().is_some_and(|c| c.is_ascii_alphanumeric());
    if !valid_first || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-') {
        return Err(WorkerError::Registration(format!(
            "invalid {kind} id \"{id}\": use only letters, digits, \"_\" and \"-\", and start with a letter or digit"
        )));
    }
    Ok(())
}
