use crate::{
    error::WorkerError,
    protocol::{self, PLANS_STREAM, RunTaskNode},
};
use async_nats::jetstream::{self, message::PublishMessage, stream::LastRawMessageErrorKind};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RunPlan {
    pub workflow_id: String,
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

    pub async fn get(&self, run_id: &str) -> Result<Option<RunPlan>, WorkerError> {
        validate_run_id(run_id)?;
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

    pub async fn put_if_absent(&self, run_id: &str, plan: RunPlan) -> Result<RunPlan, WorkerError> {
        validate_run_id(run_id)?;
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

fn validate_run_id(run_id: &str) -> Result<(), WorkerError> {
    let valid = !run_id.is_empty()
        && run_id
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '-'));
    if valid {
        Ok(())
    } else {
        Err(WorkerError::protocol("the run ID is not valid"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_ids_must_fit_in_one_nats_subject_segment() {
        assert!(validate_run_id("run-1_ok").is_ok());
        assert!(validate_run_id("run.1").is_err());
        assert!(validate_run_id("").is_err());
    }
}
