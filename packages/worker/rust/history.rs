use crate::{
    error::WorkerError,
    protocol::{self, HISTORY_STREAM, RunTaskNode},
    result_store::{ResultKey, TaskOutcome, TaskResult},
};
use async_nats::jetstream::{self, message::PublishMessage, stream::LastRawMessageErrorKind};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ResultReceipt {
    pub status: ResultStatus,
    pub result_key: ResultKey,
    pub attempt: u32,
    pub at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub node: Option<RunTaskNode>,
}

impl ResultReceipt {
    pub fn new(result_key: ResultKey, result: &TaskResult) -> Self {
        Self {
            status: ResultStatus::from(&result.outcome),
            result_key,
            attempt: result.attempt,
            at: result.at.clone(),
            node: result.node.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ResultStatus {
    Completed,
    Failed,
}

impl From<&TaskOutcome> for ResultStatus {
    fn from(outcome: &TaskOutcome) -> Self {
        match outcome {
            TaskOutcome::Completed { .. } => Self::Completed,
            TaskOutcome::Failed { .. } => Self::Failed,
        }
    }
}

#[derive(Clone)]
pub(crate) struct NatsHistoryStore {
    context: jetstream::Context,
}

impl NatsHistoryStore {
    pub fn new(context: jetstream::Context) -> Self {
        Self { context }
    }

    pub async fn get(&self, key: &ResultKey) -> Result<Option<ResultReceipt>, WorkerError> {
        let stream = self
            .context
            .get_stream(HISTORY_STREAM)
            .await
            .map_err(WorkerError::nats)?;
        let subject = protocol::history_subject(&key.run_id, &key.execution_id);
        match stream.get_last_raw_message_by_subject(&subject).await {
            Ok(message) => serde_json::from_slice(&message.payload)
                .map(Some)
                .map_err(WorkerError::protocol),
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => Ok(None),
            Err(error) => Err(WorkerError::nats(error)),
        }
    }

    pub async fn put_if_absent(
        &self,
        key: &ResultKey,
        receipt: ResultReceipt,
    ) -> Result<ResultReceipt, WorkerError> {
        let subject = protocol::history_subject(&key.run_id, &key.execution_id);
        let payload = Bytes::from(serde_json::to_vec(&receipt).map_err(WorkerError::protocol)?);
        let publish = PublishMessage::build()
            .payload(payload)
            .expected_last_subject_sequence(0);
        if let Ok(ack) = self.context.send_publish(subject, publish).await
            && ack.await.is_ok()
        {
            return Ok(receipt);
        }
        self.get(key).await?.ok_or_else(|| {
            WorkerError::protocol("NATS did not write the history receipt. No receipt exists")
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn receipt_has_no_result_payload() {
        let key = ResultKey::new("run-1", "0");
        let result = TaskResult {
            input: json!({ "value": 3 }),
            outcome: TaskOutcome::Completed {
                output: json!({ "value": 6 }),
            },
            attempt: 1,
            at: "2026-01-01T00:00:00.000Z".into(),
            node: None,
        };

        let receipt = serde_json::to_value(ResultReceipt::new(key, &result)).unwrap();
        assert_eq!(receipt["status"], "completed");
        assert_eq!(receipt["resultKey"]["executionId"], "0");
        assert_eq!(receipt.get("input"), None);
        assert_eq!(receipt.get("output"), None);
        assert_ne!(receipt, Value::Null);
    }
}
