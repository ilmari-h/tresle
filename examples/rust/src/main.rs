use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::sync::Mutex;
use tresle_worker::{
    Client, ConnectionConfig, Project, ProjectId, StreamMode, Task, TaskContext, TaskError, Worker,
    WorkerConfig, Workflow,
};

#[derive(Clone, Deserialize, Serialize)]
struct ResearchRequest {
    topic: String,
}

#[derive(Deserialize, Serialize)]
struct Research {
    topic: String,
    sources: Vec<String>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Report {
    text: String,
}

#[derive(Clone, Deserialize, Serialize)]
struct SavedReport {
    id: usize,
    text: String,
}

#[derive(Default)]
struct FakeDatabase {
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

    async fn count(&self) -> usize {
        self.reports.lock().await.len()
    }
}

async fn fetch_sources(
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

async fn write_report((): (), input: Research, context: TaskContext) -> Result<Report, TaskError> {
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

async fn save_report(
    database: Arc<FakeDatabase>,
    input: Report,
    context: TaskContext,
) -> Result<SavedReport, TaskError> {
    context.info("saving the report to the shared database");
    Ok(database.save(input).await)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let servers =
        vec![std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into())];
    let connection = ConnectionConfig {
        servers,
        stream_mode: Some(StreamMode::Create),
        ..Default::default()
    };

    let fetch = Task::new("rust-example-fetch", 1, (), fetch_sources)?;
    let report = Task::new("rust-example-report", 1, (), write_report)?;
    let database = Arc::new(FakeDatabase::default());
    let save = Task::new("rust-example-save", 1, database.clone(), save_report)?;
    let workflow = Workflow::new("rust-example-workflow", fetch.reference())?
        .then(report.reference())
        .then(save.reference());
    let workflow_to_trigger = workflow.clone();
    let project = ProjectId::try_from("examples")?;
    let running = Worker::new(
        WorkerConfig::default(),
        vec![Project::new(
            &project,
            connection.clone(),
            vec![
                workflow.registration(),
                fetch.registration(4),
                report.registration(4),
                save.registration(4),
            ],
        )?],
    )
    .start()
    .await?;
    let client = Client::connect(project, connection).await?;

    let trigger = client
        .trigger(
            &workflow_to_trigger,
            ResearchRequest {
                topic: "async Rust".into(),
            },
        )
        .await?;
    let record = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(record) = client.get_history(&trigger.run_id, 2).await?
                && record["status"] == "completed"
            {
                return Ok::<_, tresle_worker::WorkerError>(record);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    let result: SavedReport = serde_json::from_value(record["output"].clone())?;
    println!(
        "{}: saved row {} of {}: {}",
        trigger.run_id,
        result.id,
        database.count().await,
        result.text
    );

    client.close().await?;
    running.stop().await?;
    Ok(())
}
