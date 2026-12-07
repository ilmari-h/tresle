use std::{sync::Arc, time::Duration};
use tresle_example_tasks::{
    FakeDatabase, FetchSources, ResearchRequest, SaveReport, SavedReport, WriteReport, research,
};
use tresle_worker::{
    Client, ConnectionConfig, Project, ProjectId, StreamMode, Worker, WorkerConfig, WorkerError,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let servers =
        vec![std::env::var("NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".into())];
    let connection = ConnectionConfig {
        servers,
        stream_mode: Some(StreamMode::Create),
        ..Default::default()
    };

    let database = Arc::new(FakeDatabase::default());
    let project = ProjectId::try_from("examples")?;
    let running = Worker::new(
        WorkerConfig::default(),
        vec![
            Project::new(&project, connection.clone())?
                .task(FetchSources, (), 4)
                .task(WriteReport, (), 4)
                .task(SaveReport, database.clone(), 4)
                .workflow(research()?),
        ],
    )
    .start()
    .await?;
    let client = Client::connect(project, connection).await?;

    let trigger = client
        .trigger(
            &research()?,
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
                return Ok::<_, WorkerError>(record);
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
