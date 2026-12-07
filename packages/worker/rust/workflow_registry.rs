use crate::{
    ProjectId, WorkflowId, WorkflowVersion,
    error::WorkerError,
    protocol::{self, WORKFLOWS_STREAM},
    tresle_tasks::{WorkflowStep, workflow_version},
};
use async_nats::jetstream::{self, message::PublishMessage, stream::LastRawMessageErrorKind};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WorkflowDefinition {
    pub workflow_id: WorkflowId,
    pub version: WorkflowVersion,
    pub steps: Vec<WorkflowStep>,
}

impl WorkflowDefinition {
    pub fn new(workflow_id: WorkflowId, steps: Vec<WorkflowStep>) -> Self {
        Self {
            version: workflow_version(&steps),
            workflow_id,
            steps,
        }
    }
}

type DefinitionKey = (ProjectId, WorkflowId, WorkflowVersion);

/// Workflow definitions that workers write to `TRESLE_WORKFLOWS`. An entry never changes.
#[derive(Clone)]
pub(crate) struct NatsWorkflowRegistry {
    context: jetstream::Context,
    cache: Arc<Mutex<HashMap<DefinitionKey, Arc<WorkflowDefinition>>>>,
}

impl NatsWorkflowRegistry {
    pub fn new(context: jetstream::Context) -> Self {
        Self {
            context,
            cache: Arc::default(),
        }
    }

    pub async fn get(
        &self,
        project: &ProjectId,
        workflow_id: &WorkflowId,
        version: &WorkflowVersion,
    ) -> Result<Option<Arc<WorkflowDefinition>>, WorkerError> {
        let key = (project.clone(), workflow_id.clone(), version.clone());
        if let Some(definition) = self.cache.lock().unwrap().get(&key) {
            return Ok(Some(definition.clone()));
        }
        let stream = self
            .context
            .get_stream(WORKFLOWS_STREAM)
            .await
            .map_err(WorkerError::nats)?;
        let message = match stream
            .get_last_raw_message_by_subject(&protocol::workflow_subject(
                project,
                workflow_id,
                version,
            ))
            .await
        {
            Ok(message) => message,
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => {
                return Ok(None);
            }
            Err(error) => return Err(WorkerError::nats(error)),
        };
        let definition: WorkflowDefinition =
            serde_json::from_slice(&message.payload).map_err(WorkerError::protocol)?;
        if &definition.workflow_id != workflow_id
            || &definition.version != version
            || &workflow_version(&definition.steps) != version
        {
            return Err(WorkerError::protocol(format!(
                "the registry entry for workflow \"{workflow_id}\" version {version} does not match its key"
            )));
        }
        let definition = Arc::new(definition);
        self.cache.lock().unwrap().insert(key, definition.clone());
        Ok(Some(definition))
    }

    /// Writes the definition if its key has no entry. The key is a hash of the steps, so an
    /// existing entry has the same steps.
    pub async fn register(
        &self,
        project: &ProjectId,
        definition: &WorkflowDefinition,
    ) -> Result<(), WorkerError> {
        let payload = Bytes::from(serde_json::to_vec(definition).map_err(WorkerError::protocol)?);
        let publish = PublishMessage::build()
            .payload(payload)
            .expected_last_subject_sequence(0);
        let subject =
            protocol::workflow_subject(project, &definition.workflow_id, &definition.version);
        if let Ok(ack) = self.context.send_publish(subject, publish).await
            && ack.await.is_ok()
        {
            return Ok(());
        }
        self.get(project, &definition.workflow_id, &definition.version)
            .await?
            .map(|_| ())
            .ok_or_else(|| {
                WorkerError::protocol(format!(
                    "NATS did not write workflow \"{}\" version {}",
                    definition.workflow_id, definition.version
                ))
            })
    }
}
