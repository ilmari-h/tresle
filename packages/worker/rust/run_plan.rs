use crate::{
    RunId, WorkflowId,
    error::WorkerError,
    protocol::{self, PLANS_STREAM, RunTaskNode},
};
use async_nats::jetstream::{self, message::PublishMessage, stream::LastRawMessageErrorKind};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RunPlan {
    pub workflow_id: WorkflowId,
    pub nodes: Vec<RunTaskNode>,
}

#[derive(Clone)]
pub(crate) struct NatsRunPlanStore {
    context: jetstream::Context,
}

impl NatsRunPlanStore {
    pub fn new(context: jetstream::Context) -> Self {
        Self { context }
    }

    pub async fn get(&self, run_id: &RunId) -> Result<Option<RunPlan>, WorkerError> {
        let stream = self
            .context
            .get_stream(PLANS_STREAM)
            .await
            .map_err(WorkerError::nats)?;
        match stream
            .get_last_raw_message_by_subject(&protocol::plan_subject(run_id))
            .await
        {
            Ok(message) => serde_json::from_slice(&message.payload)
                .map(Some)
                .map_err(WorkerError::protocol),
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => Ok(None),
            Err(error) => Err(WorkerError::nats(error)),
        }
    }

    pub async fn put_if_absent(
        &self,
        run_id: &RunId,
        plan: RunPlan,
    ) -> Result<RunPlan, WorkerError> {
        let payload = Bytes::from(serde_json::to_vec(&plan).map_err(WorkerError::protocol)?);
        let publish = PublishMessage::build()
            .payload(payload)
            .expected_last_subject_sequence(0);
        if let Ok(ack) = self
            .context
            .send_publish(protocol::plan_subject(run_id), publish)
            .await
            && ack.await.is_ok()
        {
            return Ok(plan);
        }
        let existing = self
            .get(run_id)
            .await?
            .ok_or_else(|| WorkerError::protocol("NATS did not write the run plan"))?;
        if existing != plan {
            return Err(WorkerError::protocol(
                "the run ID already has a different workflow plan",
            ));
        }
        Ok(existing)
    }
}
