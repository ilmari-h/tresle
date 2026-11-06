use crate::error::WorkerError;
use async_nats::HeaderMap;
use serde::{Deserialize, Serialize};

pub const TASKS_STREAM: &str = "TRESLE_TASKS";
pub const HISTORY_STREAM: &str = "TRESLE_HISTORY";
pub const RESULTS_STREAM: &str = "TRESLE_RESULTS";
pub const ADVISORIES_STREAM: &str = "TRESLE_ADVISORIES";
pub const REAPER_CONSUMER: &str = "reaper";

pub const HEADER_RUN_ID: &str = "Tresle-Run-Id";
pub const HEADER_STEP: &str = "Tresle-Step";
pub const HEADER_WORKFLOW_ID: &str = "Tresle-Workflow";
pub const HEADER_WORKFLOW_START: &str = "Tresle-Workflow-Start";
pub const HEADER_NODE: &str = "Tresle-Node";
pub const HEADER_NEXT: &str = "Tresle-Next";

pub fn task_subject(id: &str) -> String {
    format!("tresle.task.{id}")
}
pub fn history_subject(run_id: &str, key: &str) -> String {
    format!("tresle.history.{run_id}.{key}")
}
pub fn result_subject(run_id: &str, execution_id: &str) -> String {
    format!("tresle.result.{run_id}.{execution_id}")
}
pub fn event_subject(run_id: &str, event_id: &str) -> String {
    format!("tresle.history.{run_id}.event.{event_id}")
}
pub fn task_consumer(id: &str) -> String {
    format!("task_{id}")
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
        let headers = StepHeaders {
            run_id: fixture.run_id,
            step: fixture.step,
            workflow_id: Some(fixture.workflow_id),
            workflow_start: false,
            node: None,
            next: vec![],
        }
        .to_headers()
        .unwrap();
        for (name, value) in fixture.headers {
            assert_eq!(headers.get(name.as_str()).unwrap().as_str(), value);
        }
    }

    #[test]
    fn workflow_starts_have_an_explicit_marker() {
        let headers = StepHeaders {
            run_id: "run-1".into(),
            step: 0,
            workflow_id: Some("workflow-1".into()),
            workflow_start: true,
            node: None,
            next: vec![],
        }
        .to_headers()
        .unwrap();
        assert_eq!(headers.get(HEADER_WORKFLOW_START).unwrap().as_str(), "true");
        assert!(StepHeaders::read(Some(&headers)).unwrap().workflow_start);
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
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
pub struct StepHeaders {
    pub run_id: String,
    pub step: u32,
    pub workflow_id: Option<String>,
    pub workflow_start: bool,
    pub node: Option<RunTaskNode>,
    pub next: Vec<RunTaskNode>,
}

impl StepHeaders {
    pub fn read(headers: Option<&HeaderMap>) -> Result<Self, WorkerError> {
        let run_id = header(headers, HEADER_RUN_ID).ok_or_else(|| {
            WorkerError::protocol("message has no valid Tresle-Run-Id or Tresle-Step header")
        })?;
        let step = header(headers, HEADER_STEP)
            .unwrap_or_else(|| "0".into())
            .parse::<u32>()
            .map_err(|_| {
                WorkerError::protocol("message has no valid Tresle-Run-Id or Tresle-Step header")
            })?;
        let workflow_id = header(headers, HEADER_WORKFLOW_ID).filter(|value| !value.is_empty());
        let workflow_start = header(headers, HEADER_WORKFLOW_START).as_deref() == Some("true");
        let node = parse_header(headers, HEADER_NODE)?;
        let next = parse_header(headers, HEADER_NEXT)?.unwrap_or_default();
        Ok(Self {
            run_id,
            step,
            workflow_id,
            workflow_start,
            node,
            next,
        })
    }

    pub fn to_headers(&self) -> Result<HeaderMap, WorkerError> {
        let mut headers = HeaderMap::new();
        headers.insert(HEADER_RUN_ID, self.run_id.as_str());
        headers.insert(HEADER_STEP, self.step.to_string().as_str());
        if let Some(value) = &self.workflow_id {
            headers.insert(HEADER_WORKFLOW_ID, value.as_str());
        }
        if self.workflow_start {
            headers.insert(HEADER_WORKFLOW_START, "true");
        }
        if let Some(value) = &self.node {
            let json = serde_json::to_string(value).map_err(WorkerError::protocol)?;
            headers.insert(HEADER_NODE, json.as_str());
        }
        if !self.next.is_empty() {
            let json = serde_json::to_string(&self.next).map_err(WorkerError::protocol)?;
            headers.insert(HEADER_NEXT, json.as_str());
        }
        Ok(headers)
    }
}

fn header(headers: Option<&HeaderMap>, name: &str) -> Option<String> {
    headers?.get(name).map(ToString::to_string)
}

fn parse_header<T: for<'de> Deserialize<'de>>(
    headers: Option<&HeaderMap>,
    name: &str,
) -> Result<Option<T>, WorkerError> {
    let Some(value) = header(headers, name) else {
        return Ok(None);
    };
    serde_json::from_str(&value)
        .map(Some)
        .map_err(|_| WorkerError::protocol(format!("message has an invalid {name} header")))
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
