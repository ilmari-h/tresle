use crate::{
    ExecutionId, ProjectId, RunId, TaskId, WorkflowId, WorkflowVersion, error::WorkerError,
};
use async_nats::HeaderMap;
use serde::{Deserialize, Serialize};

pub const TASKS_STREAM: &str = "TRESLE_TASKS";
pub const HISTORY_STREAM: &str = "TRESLE_HISTORY";
pub const RESULTS_STREAM: &str = "TRESLE_RESULTS";
pub const WORKFLOWS_STREAM: &str = "TRESLE_WORKFLOWS";
pub const ADVISORIES_STREAM: &str = "TRESLE_ADVISORIES";
pub const REAPER_CONSUMER: &str = "reaper";

pub const HEADER_RUN_ID: &str = "Tresle-Run-Id";
pub const HEADER_STEP: &str = "Tresle-Step";
pub const HEADER_WORKFLOW_ID: &str = "Tresle-Workflow";
pub const HEADER_WORKFLOW_START: &str = "Tresle-Workflow-Start";
pub const HEADER_WORKFLOW_VERSION: &str = "Tresle-Workflow-Version";

pub fn task_subject(project: &ProjectId, id: &TaskId, version: u32) -> String {
    format!("tresle.task.{project}.{id}.{version}")
}
pub fn parse_task_subject(subject: &str) -> Result<(ProjectId, TaskId, u32), WorkerError> {
    let invalid = || WorkerError::protocol(format!("invalid task subject \"{subject}\""));
    let mut parts = subject
        .strip_prefix("tresle.task.")
        .ok_or_else(invalid)?
        .split('.');
    let (Some(project), Some(id), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(invalid());
    };
    let project = project.parse::<ProjectId>().map_err(|_| invalid())?;
    let id = id.parse::<TaskId>().map_err(|_| invalid())?;
    let version = version.parse::<u32>().map_err(|_| invalid())?;
    Ok((project, id, version))
}
pub fn history_subject(project: &ProjectId, run_id: &RunId, execution_id: &ExecutionId) -> String {
    format!("tresle.history.{project}.{run_id}.{execution_id}")
}
pub fn result_subject(project: &ProjectId, run_id: &RunId, execution_id: &ExecutionId) -> String {
    format!("tresle.result.{project}.{run_id}.{execution_id}")
}
pub fn workflow_subject(
    project: &ProjectId,
    workflow_id: &WorkflowId,
    version: &WorkflowVersion,
) -> String {
    format!("tresle.workflow.{project}.{workflow_id}.{version}")
}
pub fn event_subject(project: &ProjectId, run_id: &RunId, event_id: &str) -> String {
    format!("tresle.history.{project}.{run_id}.event.{event_id}")
}
pub fn task_consumer(project: &ProjectId, id: &TaskId, version: u32) -> String {
    format!("{project}_task_{id}_v{version}")
}
/// The `Nats-Msg-Id` of a task message. `TRESLE_TASKS` drops a second message with the same ID.
pub fn step_message_id(project: &ProjectId, run_id: &RunId, step: u32) -> String {
    format!("{project}:{run_id}:{step}")
}

pub fn trigger_headers(
    run_id: &RunId,
    workflow: Option<(&WorkflowId, &WorkflowVersion)>,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(HEADER_RUN_ID, run_id.as_str());
    if let Some((workflow_id, version)) = workflow {
        headers.insert(HEADER_WORKFLOW_START, workflow_id.as_str());
        headers.insert(HEADER_WORKFLOW_VERSION, version.as_str());
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Fixture {
        project_id: String,
        task_id: String,
        task_version: u32,
        workflow_id: String,
        workflow_steps: Vec<crate::task::WorkflowStep>,
        workflow_version: String,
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
        let project = ProjectId::try_from(fixture.project_id.as_str()).unwrap();
        let task_id = TaskId::try_from(fixture.task_id.as_str()).unwrap();
        let workflow_id = WorkflowId::try_from(fixture.workflow_id.as_str()).unwrap();
        let version = fixture.task_version;
        assert_eq!(
            task_subject(&project, &task_id, version),
            fixture.subjects["task"]
        );
        assert_eq!(
            task_consumer(&project, &task_id, version),
            fixture.consumers["task"]
        );
        assert_eq!(
            parse_task_subject(&fixture.subjects["task"]).unwrap(),
            (project.clone(), task_id.clone(), version)
        );
        let run_id = RunId::try_from(fixture.run_id.as_str()).unwrap();
        assert_eq!(
            step_message_id(&project, &run_id, fixture.step),
            fixture.message_ids["step"]
        );
        let execution_id = ExecutionId::for_step(fixture.step);
        assert_eq!(
            history_subject(&project, &run_id, &execution_id),
            fixture.subjects["history"]
        );
        assert_eq!(
            result_subject(&project, &run_id, &execution_id),
            fixture.subjects["result"]
        );
        assert_eq!(
            event_subject(&project, &run_id, "run-1:2:1:task_started"),
            fixture.subjects["event"]
        );
        let version = crate::task::workflow_version(&fixture.workflow_steps);
        assert_eq!(version.as_str(), fixture.workflow_version);
        assert_eq!(
            workflow_subject(&project, &workflow_id, &version),
            fixture.subjects["workflow"]
        );
        let headers = workflow_step_headers(&run_id, &workflow_id, &version, fixture.step);
        assert!(headers.get("Tresle-Node").is_none());
        assert!(headers.get("Tresle-Next").is_none());
        for (name, value) in fixture.headers {
            assert_eq!(headers.get(name.as_str()).unwrap().as_str(), value);
        }
    }

    #[test]
    fn a_task_subject_needs_a_version() {
        assert!(parse_task_subject("tresle.task.project.sample").is_err());
        assert!(parse_task_subject("tresle.task.project.sample.x").is_err());
        assert!(parse_task_subject("tresle.task.project.sample.1.2").is_err());
        assert!(parse_task_subject("tresle.task.sample.1").is_err());
        assert!(parse_task_subject("tresle.task.bad_project.sample.1").is_err());
    }

    #[test]
    fn standalone_headers_cannot_define_the_step() {
        let mut headers = trigger_headers(&RunId::try_from("run-1").unwrap(), None);
        headers.insert(HEADER_STEP, "9");

        assert!(matches!(
            IncomingTaskHeaders::read(Some(&headers)).unwrap(),
            IncomingTaskHeaders::Standalone { run_id } if run_id.as_str() == "run-1"
        ));
    }

    #[test]
    fn workflow_headers_need_a_version() {
        let mut headers = workflow_step_headers(
            &RunId::try_from("run-1").unwrap(),
            &WorkflowId::try_from("workflow-1").unwrap(),
            &WorkflowVersion::try_from("0123456789abcdef").unwrap(),
            1,
        );
        headers.insert(HEADER_WORKFLOW_VERSION, "");
        assert!(IncomingTaskHeaders::read(Some(&headers)).is_err());
    }

    #[test]
    fn workflow_continuations_cannot_use_step_zero() {
        let headers = workflow_step_headers(
            &RunId::try_from("run-1").unwrap(),
            &WorkflowId::try_from("workflow-1").unwrap(),
            &WorkflowVersion::try_from("0123456789abcdef").unwrap(),
            0,
        );
        assert!(IncomingTaskHeaders::read(Some(&headers)).is_err());
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunTaskNode {
    pub node_id: String,
    pub step: u32,
    pub task_id: TaskId,
    pub task_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_version: Option<WorkflowVersion>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_workflow_id: Option<WorkflowId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workflow_path: Vec<WorkflowId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_node_id: Option<String>,
}

#[derive(Clone, Debug)]
pub enum IncomingTaskHeaders {
    // A standalone task execution
    Standalone {
        run_id: RunId,
    },

    // Step 0 of a workflow run
    WorkflowStart {
        run_id: RunId,
        workflow_id: WorkflowId,
        version: WorkflowVersion,
    },

    // Relies on the previous step being completed
    WorkflowStep {
        run_id: RunId,
        workflow_id: WorkflowId,
        version: WorkflowVersion,
        step: u32,
    },
}

impl IncomingTaskHeaders {
    pub fn read(headers: Option<&HeaderMap>) -> Result<Self, WorkerError> {
        let run_id = header(headers, HEADER_RUN_ID)
            .ok_or_else(|| WorkerError::protocol("message has no Tresle-Run-Id header"))?
            .parse::<RunId>()
            .map_err(|error| {
                WorkerError::protocol(format!(
                    "message has an invalid Tresle-Run-Id header: {error}"
                ))
            })?;
        let workflow_id = header(headers, HEADER_WORKFLOW_ID)
            .map(|value| WorkflowId::try_from(value).map_err(WorkerError::protocol))
            .transpose()?;
        let workflow_start = header(headers, HEADER_WORKFLOW_START)
            .map(|value| WorkflowId::try_from(value).map_err(WorkerError::protocol))
            .transpose()?;
        let version = || {
            header(headers, HEADER_WORKFLOW_VERSION)
                .ok_or_else(|| WorkerError::protocol("a workflow task has no version"))?
                .parse::<WorkflowVersion>()
                .map_err(WorkerError::protocol)
        };
        match (workflow_id, workflow_start) {
            (None, None) => Ok(Self::Standalone { run_id }),
            (None, Some(workflow_id)) => Ok(Self::WorkflowStart {
                run_id,
                workflow_id,
                version: version()?,
            }),
            (Some(workflow_id), None) => {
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
                    version: version()?,
                    step,
                })
            }
            _ => Err(WorkerError::protocol("ambiguous headers")),
        }
    }
}

pub fn workflow_step_headers(
    run_id: &RunId,
    workflow_id: &WorkflowId,
    version: &WorkflowVersion,
    step: u32,
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(HEADER_RUN_ID, run_id.as_str());
    headers.insert(HEADER_STEP, step.to_string().as_str());
    headers.insert(HEADER_WORKFLOW_ID, workflow_id.as_str());
    headers.insert(HEADER_WORKFLOW_VERSION, version.as_str());
    headers
}

fn header(headers: Option<&HeaderMap>, name: &str) -> Option<String> {
    headers?.get(name).map(ToString::to_string)
}
