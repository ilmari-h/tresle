use super::{Engine, execute_task, poller::run_poller, reaper::Reaper, upsert_consumer};
use crate::{
    ProjectId,
    error::WorkerError,
    protocol::{self, TASKS_STREAM},
    task::UntypedTask,
};
use async_nats::jetstream::consumer::PullConsumer;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tracing::{info, instrument::WithSubscriber};

/// The consumer of one task and its reaper, ready for the pollers.
pub(super) struct TaskConsumer {
    engine: Arc<Engine>,
    project: ProjectId,
    task: UntypedTask,
    concurrency: usize,
    consumer: PullConsumer,
    reaper: Reaper,
}

impl TaskConsumer {
    /// Creates or updates the task consumer and its reaper consumer.
    pub(super) async fn create(
        engine: &Arc<Engine>,
        project: &ProjectId,
        task: UntypedTask,
        concurrency: usize,
    ) -> Result<Self, WorkerError> {
        let consumer = upsert_consumer(
            engine,
            TASKS_STREAM,
            &protocol::task_consumer(project, &task.id, task.version),
            Some(protocol::task_subject(project, &task.id, task.version)),
            task.retry.max_attempts as i64,
        )
        .await?;
        let reaper = Reaper::create(engine, project, &task, &consumer).await?;
        info!(
            "registered task {}/{}@v{} (concurrency {concurrency})",
            project, task.id, task.version
        );
        Ok(Self {
            engine: engine.clone(),
            project: project.clone(),
            task,
            concurrency,
            consumer,
            reaper,
        })
    }

    /// Starts `concurrency` task pollers and one reaper poller.
    /// Each task poller executes one task at a time.
    pub(super) fn spawn(self) -> Vec<JoinHandle<()>> {
        let Self {
            engine,
            project,
            task,
            concurrency,
            consumer,
            reaper,
        } = self;
        let mut pollers = vec![reaper.spawn()];
        for _ in 0..concurrency {
            let engine = engine.clone();
            let project = project.clone();
            let task = task.clone();
            let consumer = consumer.clone();
            let log_dispatch = engine.log_dispatch.clone();
            pollers.push(tokio::spawn(
                async move {
                    run_poller(engine, consumer, move |engine, message| {
                        let project = project.clone();
                        let task = task.clone();
                        async move { execute_task(engine, project, task, message).await }
                    })
                    .await;
                }
                .with_subscriber(log_dispatch),
            ));
        }
        pollers
    }
}
