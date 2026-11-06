use crate::{
    config::WorkerConfig,
    error::WorkerError,
    protocol::{self, RunTaskNode, StepHeaders},
    result_store::{NatsResultsStore, ResultKey, ResultsStore, TaskResult},
    task::Workflow,
    worker::{connect, ensure_streams},
};
use async_nats::jetstream::{self, message::PublishMessage};
use bytes::Bytes;
use serde::Serialize;
use serde_json::json;
use std::{
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static RUN_SEQUENCE: AtomicU64 = AtomicU64::new(1);

pub struct Client {
    connection: async_nats::Client,
    jetstream: jetstream::Context,
    results_store: Arc<dyn ResultsStore>,
}

#[derive(Clone, Debug)]
pub struct TriggerResult {
    pub run_id: String,
    pub enqueued: bool,
}

impl Client {
    pub async fn connect(config: WorkerConfig) -> Result<Self, WorkerError> {
        config.validate().map_err(WorkerError::Config)?;
        let connection = connect(&config).await?;
        let jetstream = jetstream::new(connection.clone());
        ensure_streams(&jetstream, config.stream_mode()).await?;
        let results_store = Arc::new(NatsResultsStore::new(jetstream.clone()));
        Ok(Self {
            connection,
            jetstream,
            results_store,
        })
    }

    pub async fn trigger_workflow<I, O>(
        &self,
        workflow: &Workflow<I, O>,
        input: I,
    ) -> Result<TriggerResult, WorkerError>
    where
        I: Serialize,
    {
        let first = workflow.steps.first().ok_or_else(|| {
            WorkerError::Registration(format!("workflow \"{}\" has no tasks", workflow.id))
        })?;
        let run_id = new_run_id();
        let payload = Bytes::from(
            serde_json::to_vec(&json!({ "input": input })).map_err(WorkerError::protocol)?,
        );
        let publish = PublishMessage::build()
            .payload(payload)
            .headers(
                StepHeaders {
                    run_id: run_id.clone(),
                    step: 0,
                    workflow_id: Some(workflow.id.clone()),
                    workflow_start: true,
                    node: Some(RunTaskNode {
                        node_id: format!("{run_id}:0"),
                        step: 0,
                        task_id: first.task_id.clone(),
                        parent_workflow_id: None,
                        workflow_path: vec![],
                        parent_node_id: None,
                    }),
                    next: vec![],
                }
                .to_headers()?,
            )
            .message_id(format!("{run_id}:0"));
        let ack = self
            .jetstream
            .send_publish(protocol::task_subject(&first.task_id), publish)
            .await
            .map_err(WorkerError::nats)?
            .await
            .map_err(WorkerError::nats)?;
        Ok(TriggerResult {
            run_id,
            enqueued: !ack.duplicate,
        })
    }

    pub async fn get_history(
        &self,
        run_id: &str,
        step: u32,
    ) -> Result<Option<serde_json::Value>, WorkerError> {
        self.get_result(&ResultKey::for_step(run_id, step))
            .await?
            .map(serde_json::to_value)
            .transpose()
            .map_err(WorkerError::protocol)
    }

    pub async fn get_result(&self, key: &ResultKey) -> Result<Option<TaskResult>, WorkerError> {
        self.results_store.get(key).await.map_err(Into::into)
    }

    pub async fn close(&self) -> Result<(), WorkerError> {
        self.connection.drain().await.map_err(WorkerError::nats)
    }
}

fn new_run_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    let sequence = RUN_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    format!("rust-{nanos}-{sequence}")
}
