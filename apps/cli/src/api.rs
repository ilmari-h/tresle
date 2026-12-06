use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

/// The HTTP API of `apps/server`.
#[derive(Clone)]
pub struct Api {
    base: String,
    http: reqwest::Client,
}

impl Api {
    pub fn new(base: &str) -> Self {
        Self {
            base: base.trim_end_matches('/').to_owned(),
            http: reqwest::Client::new(),
        }
    }

    pub async fn raw(&self, path: &str) -> Result<Value> {
        self.get(path).await
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        let url = format!("{}{path}", self.base);
        let response = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("cannot reach the tresle server at {}", self.base))?;
        let status = response.status();
        if !status.is_success() {
            let body: Value = response.json().await.unwrap_or(Value::Null);
            let message = body["error"].as_str().unwrap_or("no error message");
            bail!("{url}: {status}: {message}");
        }
        response
            .json()
            .await
            .with_context(|| format!("{url}: invalid response"))
    }

    pub async fn workers(&self) -> Result<Vec<Worker>> {
        Ok(self.get::<WorkerList>(&workers_path()).await?.workers)
    }

    pub async fn projects(&self) -> Result<Vec<Project>> {
        Ok(self.get::<ProjectList>(&projects_path()).await?.projects)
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

    pub async fn run(&self, project: &str, run_id: &str) -> Result<RunDetail> {
        self.get(&run_path(project, run_id)).await
    }
}

pub fn workers_path() -> String {
    "/api/workers".into()
}
pub fn projects_path() -> String {
    "/api/projects".into()
}
pub fn runs_path(cursor: Option<&str>) -> String {
    match cursor {
        Some(cursor) => format!("/api/runs?limit=100&cursor={cursor}"),
        None => "/api/runs?limit=100".into(),
    }
}
pub fn run_path(project: &str, run_id: &str) -> String {
    format!("/api/runs/{project}/{run_id}/status")
}

#[derive(Deserialize)]
struct WorkerList {
    workers: Vec<Worker>,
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
    pub projects: Vec<WorkerProject>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerProject {
    pub project_id: String,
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

#[derive(Deserialize)]
struct ProjectList {
    projects: Vec<Project>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub project_id: String,
    pub workers: usize,
    pub tasks: Vec<TaskQueue>,
    pub workflows: Vec<WorkflowVersions>,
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

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowVersions {
    pub workflow_id: String,
    pub versions: Vec<String>,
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
    Running,
    Completed,
    Failed,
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

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunDetail {
    #[serde(flatten)]
    pub summary: RunSummary,
    pub tasks: Vec<TaskView>,
    pub duration_ms: Option<u64>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    pub task_id: String,
    /// Workflow IDs from the root workflow to the workflow that holds this task.
    #[serde(default)]
    pub workflow_path: Vec<String>,
    pub status: TaskStatus,
    pub attempt: u32,
    pub output: Option<Value>,
    pub error: Option<TaskError>,
    pub duration_ms: Option<u64>,
}

#[derive(Clone, Deserialize)]
pub struct TaskError {
    pub name: String,
    pub message: String,
}
