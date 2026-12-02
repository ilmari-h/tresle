use crate::{
    ExecutionId, ProjectId, RunId,
    config::ConnectionConfig,
    error::WorkerError,
    nats::{connect, ensure_streams},
    protocol,
    task::Triggerable,
    workflow_registry::NatsWorkflowRegistry,
};
use async_nats::jetstream::{self, message::PublishMessage};
use bytes::Bytes;
use serde::Serialize;
use serde_json::json;
use std::sync::Arc;
use tresle_results_store::{NatsResultsStore, ResultKey, ResultsStore, TaskResult};

/// Triggers and reads the runs of one project.
pub struct Client {
    project: ProjectId,
    connection: async_nats::Client,
    jetstream: jetstream::Context,
    results_store: Arc<dyn ResultsStore>,
    workflow_registry: NatsWorkflowRegistry,
}

#[derive(Clone, Debug)]
pub struct TriggerResult {
    pub run_id: String,
    pub enqueued: bool,
}

impl Client {
    pub async fn connect(
        project: ProjectId,
        config: ConnectionConfig,
    ) -> Result<Self, WorkerError> {
        config.validate().map_err(WorkerError::Config)?;
        let connection = connect(&config).await?;
        let jetstream = jetstream::new(connection.clone());
        ensure_streams(&jetstream, config.stream_mode(), true).await?;
        let results_store = Arc::new(NatsResultsStore::new(jetstream.clone()));
        let workflow_registry = NatsWorkflowRegistry::new(jetstream.clone());
        Ok(Self {
            project,
            connection,
            jetstream,
            results_store,
            workflow_registry,
        })
    }

    pub async fn trigger<I: Serialize>(
        &self,
        target: &impl Triggerable<I>,
        input: I,
    ) -> Result<TriggerResult, WorkerError> {
        self.trigger_with_run_id(target, input, RunId::generate())
            .await
    }

    /// A second trigger with the same run id does not enqueue the run again.
    /// A workflow trigger fails when no worker registered this version of the workflow.
    pub async fn trigger_with_run_id<I: Serialize>(
        &self,
        target: &impl Triggerable<I>,
        input: I,
        run_id: RunId,
    ) -> Result<TriggerResult, WorkerError> {
        let (first, version) = target
            .first_task()
            .ok_or_else(|| WorkerError::Registration("a workflow has no tasks".into()))?;
        let workflow = target.workflow();
        if let Some((workflow_id, version)) = &workflow
            && self
                .workflow_registry
                .get(&self.project, workflow_id, version)
                .await?
                .is_none()
        {
            return Err(WorkerError::Registration(format!(
                "workflow \"{workflow_id}\" version {version} is not registered by any worker"
            )));
        }
        let payload = Bytes::from(
            serde_json::to_vec(&json!({ "input": input })).map_err(WorkerError::protocol)?,
        );
        let publish = PublishMessage::build()
            .payload(payload)
            .headers(protocol::trigger_headers(
                &run_id,
                workflow
                    .as_ref()
                    .map(|(workflow_id, version)| (*workflow_id, version)),
            ))
            .message_id(protocol::step_message_id(&self.project, &run_id, 0));
        let ack = self
            .jetstream
            .send_publish(
                protocol::task_subject(&self.project, first, version),
                publish,
            )
            .await
            .map_err(WorkerError::nats)?
            .await
            .map_err(WorkerError::nats)?;
        Ok(TriggerResult {
            run_id: run_id.to_string(),
            enqueued: !ack.duplicate,
        })
    }

    pub async fn get_history(
        &self,
        run_id: &str,
        step: u32,
    ) -> Result<Option<serde_json::Value>, WorkerError> {
        let run_id = RunId::try_from(run_id).map_err(WorkerError::protocol)?;
        self.get_result(&run_id, &ExecutionId::for_step(step))
            .await?
            .map(serde_json::to_value)
            .transpose()
            .map_err(WorkerError::protocol)
    }

    pub async fn get_result(
        &self,
        run_id: &RunId,
        execution_id: &ExecutionId,
    ) -> Result<Option<TaskResult>, WorkerError> {
        let key = ResultKey::new(self.project.clone(), run_id.clone(), execution_id.clone());
        self.results_store.get(&key).await.map_err(Into::into)
    }

    /// Default: `NatsResultsStore` on the connection of the client.
    pub fn with_result_store(mut self, results_store: Arc<dyn ResultsStore>) -> Self {
        self.results_store = results_store;
        self
    }

    pub fn project(&self) -> &ProjectId {
        &self.project
    }

    pub async fn close(&self) -> Result<(), WorkerError> {
        self.connection.drain().await.map_err(WorkerError::nats)
    }
}
