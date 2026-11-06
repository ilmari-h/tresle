use super::{ResultKey, ResultsStore, ResultsStoreError, TaskResult};
use crate::protocol::{self, RESULTS_STREAM};
use async_nats::jetstream::{self, message::PublishMessage, stream::LastRawMessageErrorKind};
use async_trait::async_trait;
use bytes::Bytes;

#[derive(Clone)]
pub struct NatsResultsStore {
    context: jetstream::Context,
}

impl NatsResultsStore {
    pub fn new(context: jetstream::Context) -> Self {
        Self { context }
    }

    // Result keys become NATS subject segments. Reject characters that can change the subject structure.
    fn subject(&self, key: &ResultKey) -> Result<String, ResultsStoreError> {
        if !valid_segment(&key.run_id) || !valid_segment(&key.execution_id) {
            return Err(ResultsStoreError::InvalidKey(format!(
                "{}:{}",
                key.run_id, key.execution_id
            )));
        }
        Ok(protocol::result_subject(&key.run_id, &key.execution_id))
    }

    // A publish error can occur after NATS stores the result. Read the key to find the winning result.
    async fn resolve_put_error(
        &self,
        key: &ResultKey,
        error: impl std::fmt::Display,
    ) -> Result<TaskResult, ResultsStoreError> {
        match self.get(key).await? {
            Some(result) => Ok(result),
            None => Err(ResultsStoreError::Backend(error.to_string())),
        }
    }
}

#[async_trait]
impl ResultsStore for NatsResultsStore {
    async fn get(&self, key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError> {
        let subject = self.subject(key)?;
        let stream = self
            .context
            .get_stream(RESULTS_STREAM)
            .await
            .map_err(|error| ResultsStoreError::Backend(error.to_string()))?;
        match stream.get_last_raw_message_by_subject(&subject).await {
            Ok(message) => serde_json::from_slice(&message.payload)
                .map(Some)
                .map_err(|error| ResultsStoreError::Serialization(error.to_string())),
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => Ok(None),
            Err(error) => Err(ResultsStoreError::Backend(error.to_string())),
        }
    }

    async fn put_if_absent(
        &self,
        key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError> {
        let subject = self.subject(key)?;
        let payload = Bytes::from(
            serde_json::to_vec(&result)
                .map_err(|error| ResultsStoreError::Serialization(error.to_string()))?,
        );
        // Sequence zero creates the result only when the subject has no message.
        let publish = PublishMessage::build()
            .payload(payload)
            .expected_last_subject_sequence(0);
        let ack = match self.context.send_publish(subject, publish).await {
            Ok(ack) => ack,
            Err(error) => return self.resolve_put_error(key, error).await,
        };
        match ack.await {
            Ok(_) => Ok(result),
            Err(error) => self.resolve_put_error(key, error).await,
        }
    }
}

fn valid_segment(value: &str) -> bool {
    !value.is_empty()
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "_-:".contains(character))
}
