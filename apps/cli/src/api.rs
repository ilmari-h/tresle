use anyhow::{Context, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

/// The HTTP API of `apps/server`.
#[derive(Clone)]
pub struct Api {
    base: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl Api {
    pub fn new(base: &str, token: Option<String>) -> Self {
        Self {
            base: base.trim_end_matches('/').to_owned(),
            token,
            http: reqwest::Client::new(),
        }
    }

    /// `ws://` for `http://`, and `wss://` for `https://`.
    pub fn websocket_url(&self) -> String {
        format!("{}/ws", self.base.replacen("http", "ws", 1))
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    pub async fn raw(&self, path: &str) -> Result<Value> {
        self.get(path).await
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        self.send(self.http.get(format!("{}{path}", self.base)), path)
            .await
    }

    async fn send<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
        path: &str,
    ) -> Result<T> {
        let url = format!("{}{path}", self.base);
        let request = match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        };
        let response = request
            .send()
            .await
            .with_context(|| format!("cannot reach the tresle server at {}", self.base))?;
        let status = response.status();
        if !status.is_success() {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let message = body["error"].as_str().unwrap_or("no error message");
            return Err(StatusError {
                status,
                text: format!("{url}: {status}: {message}"),
            }
            .into());
        }
        response
            .json()
            .await
            .with_context(|| format!("{url}: invalid response"))
    }

    /// The raw response of `GET path`, and its array `field` as typed items.
    pub async fn raw_list<T: DeserializeOwned>(
        &self,
        path: &str,
        field: &str,
    ) -> Result<(Value, Vec<T>)> {
        let value = self.raw(path).await?;
        let items = serde_json::from_value(value[field].clone())
            .with_context(|| format!("{path}: invalid response"))?;
        Ok((value, items))
    }

    /// All pages of the run list, newest first, up to `limit` runs.
    pub async fn runs(&self, limit: usize) -> Result<Vec<RunSummary>> {
        let mut runs = Vec::new();
        let mut cursor: Option<String> = None;
        while runs.len() < limit {
            let page: RunList = self.get(&runs_path(cursor.as_deref())).await?;
            runs.extend(page.runs);
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        runs.truncate(limit);
        Ok(runs)
    }

    pub async fn run(&self, run_id: &str) -> Result<RunDetail> {
        self.get(&run_path(run_id)).await
    }

    /// The run with no outputs of completed tasks. `step` gives each output.
    pub async fn run_without_outputs(&self, run_id: &str) -> Result<RunDetail> {
        self.get(&format!("{}?outputs=false", run_path(run_id)))
            .await
    }

    /// The stored result of one step. `None` until the step finishes.
    pub async fn step(&self, run_id: &str, step: &str) -> Result<Option<StepResult>> {
        let path = format!("{}/steps/{step}", run_path(run_id));
        match self.get(&path).await {
            Ok(result) => Ok(Some(result)),
            Err(error)
                if error
                    .downcast_ref::<StatusError>()
                    .is_some_and(|error| error.status == reqwest::StatusCode::NOT_FOUND) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Needs an admin token.
    pub async fn mint_token(&self, project: &str, ttl: &str) -> Result<MintedToken> {
        let body = serde_json::json!({ "project": project, "ttl": ttl });
        self.send(
            self.http
                .post(format!("{}/api/tokens", self.base))
                .json(&body),
            "/api/tokens",
        )
        .await
    }
}

/// A response with a status that is not a success.
#[derive(Debug)]
pub struct StatusError {
    pub status: reqwest::StatusCode,
    text: String,
}

impl std::fmt::Display for StatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::error::Error for StatusError {}

pub fn workers_path() -> String {
    "/api/workers".into()
}
pub fn tasks_path() -> String {
    "/api/tasks".into()
}
pub fn runs_path(cursor: Option<&str>) -> String {
    match cursor {
        Some(cursor) => format!("/api/runs?limit=100&cursor={cursor}"),
        None => "/api/runs?limit=100".into(),
    }
}
pub fn run_path(run_id: &str) -> String {
    format!("/api/runs/{run_id}")
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MintedToken {
    pub token: String,
    pub expires_at: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Worker {
    pub worker_id: String,
    pub sdk: String,
    pub host: Option<String>,
    pub pid: u32,
    pub updated_at: String,
    pub uptime_ms: u64,
    pub tasks: Vec<WorkerTask>,
    pub workflows: Vec<WorkerWorkflow>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerTask {
    pub task_id: String,
    pub version: u32,
    pub concurrency: usize,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerWorkflow {
    pub workflow_id: String,
    pub version: String,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskQueue {
    pub task_id: String,
    pub version: u32,
    pub pending: u64,
    pub in_progress: usize,
    pub workers: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunList {
    runs: Vec<RunSummary>,
    next_cursor: Option<String>,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    /// No worker started the first task yet.
    Queued,
    Running,
    Completed,
    Failed,
}

impl RunStatus {
    pub fn is_finished(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }

    /// 1 for a failed run.
    pub fn exit_code(self) -> std::process::ExitCode {
        if self == Self::Failed {
            std::process::ExitCode::FAILURE
        } else {
            std::process::ExitCode::SUCCESS
        }
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TaskStatus {
    Running,
    Retrying,
    Completed,
    Failed,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    pub project_id: String,
    pub run_id: String,
    /// The task ID for a standalone task run.
    pub workflow_id: String,
    pub status: RunStatus,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub completed: usize,
    pub total: usize,
}

impl RunSummary {
    /// From the start of the run to its end, or to now for a run that did not end.
    pub fn duration_ms(&self) -> u64 {
        let ms = match &self.finished_at {
            Some(finished) => {
                crate::style::age_ms(&self.started_at) - crate::style::age_ms(finished)
            }
            None => crate::style::age_ms(&self.started_at),
        };
        ms.max(0) as u64
    }
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunDetail {
    #[serde(flatten)]
    pub summary: RunSummary,
    /// The input of the workflow. `None` for a single task: see the input of its task.
    pub input: Option<Value>,
    pub tasks: Vec<TaskView>,
    pub duration_ms: Option<u64>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    pub node_id: String,
    pub task_id: String,
    /// Workflow IDs from the root workflow to the workflow that holds this task.
    #[serde(default)]
    pub workflow_path: Vec<String>,
    pub status: TaskStatus,
    pub attempt: u32,
    /// RFC 3339.
    pub started_at: Option<String>,
    /// RFC 3339.
    pub finished_at: Option<String>,
    pub input: Option<Value>,
    pub output: Option<Value>,
    pub error: Option<TaskError>,
    pub duration_ms: Option<u64>,
}

/// The stored result of a step that finished.
#[derive(Clone, Deserialize)]
pub struct StepResult {
    pub output: Option<Value>,
    pub error: Option<TaskError>,
}

#[derive(Clone, Deserialize)]
pub struct TaskError {
    pub name: String,
    pub message: String,
}
