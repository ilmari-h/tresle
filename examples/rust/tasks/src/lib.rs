//! The tasks of the example. This crate depends only on `tresle-tasks`, so a worker and a client
//! can both use it.

use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tresle_tasks::{IdError, Task, TaskContext, TaskError, Workflow};

#[derive(Clone, Deserialize, Serialize)]
pub struct ResearchRequest {
    pub topic: String,
}

#[derive(Deserialize, Serialize)]
pub struct Research {
    pub topic: String,
    pub sources: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Report {
    pub text: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct SavedReport {
    pub id: usize,
    pub text: String,
}

#[derive(Default)]
pub struct FakeDatabase {
    reports: Mutex<Vec<Report>>,
}

impl FakeDatabase {
    async fn save(&self, report: Report) -> SavedReport {
        tokio::time::sleep(Duration::from_millis(400)).await;
        let mut reports = self.reports.lock().await;
        reports.push(report.clone());
        SavedReport {
            id: reports.len(),
            text: report.text,
        }
    }

    pub async fn count(&self) -> usize {
        self.reports.lock().await.len()
    }
}

pub struct FetchSources;

impl Task for FetchSources {
    const ID: &'static str = "rust-example-fetch";
    const VERSION: u32 = 1;
    type Input = ResearchRequest;
    type Output = Research;
    type Deps = ();

    async fn run(
        (): (),
        input: ResearchRequest,
        context: TaskContext,
    ) -> Result<Research, TaskError> {
        context.info(format!("calling two APIs for {}", input.topic));
        let docs_api = tokio::time::sleep(Duration::from_millis(600));
        let news_api = tokio::time::sleep(Duration::from_millis(900));
        tokio::join!(docs_api, news_api);
        context.info("API calls completed");
        Ok(Research {
            topic: input.topic,
            sources: vec!["docs.example/api".into(), "news.example/api".into()],
        })
    }
}

pub struct WriteReport;

impl Task for WriteReport {
    const ID: &'static str = "rust-example-report";
    const VERSION: u32 = 1;
    type Input = Research;
    type Output = Report;
    type Deps = ();

    async fn run((): (), input: Research, context: TaskContext) -> Result<Report, TaskError> {
        context.info("asking the report service to summarize the sources");
        tokio::time::sleep(Duration::from_millis(700)).await;
        Ok(Report {
            text: format!(
                "Research for {} used {} sources",
                input.topic,
                input.sources.len()
            ),
        })
    }
}

/// The worker gives the database to each run.
pub struct SaveReport;

impl Task for SaveReport {
    const ID: &'static str = "rust-example-save";
    const VERSION: u32 = 1;
    type Input = Report;
    type Output = SavedReport;
    type Deps = Arc<FakeDatabase>;

    async fn run(
        database: Arc<FakeDatabase>,
        input: Report,
        context: TaskContext,
    ) -> Result<SavedReport, TaskError> {
        context.info("saving the report to the shared database");
        Ok(database.save(input).await)
    }
}

pub fn research() -> Result<Workflow<ResearchRequest, SavedReport>, IdError> {
    Ok(Workflow::new("rust-example-workflow", FetchSources)?
        .then(WriteReport)
        .then(SaveReport))
}
