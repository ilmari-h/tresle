use super::Project;
use crate::ServerError;
use async_nats::jetstream::consumer::{DeliverPolicy, pull::OrderedConfig};
use futures_util::{StreamExt, TryStreamExt};
use serde_json::Value;
use std::time::Duration;
use tresle_worker::protocol::HISTORY_STREAM;

/// Wait for one message. A read asks only for messages that the stream already has.
const READ_WAIT: Duration = Duration::from_secs(1);

/// One message of `TRESLE_HISTORY`. `value` is an event (it has a `type` field) or a receipt.
pub(crate) struct HistoryMessage {
    pub project_id: String,
    pub run_id: String,
    /// `None` for an event.
    pub execution_id: Option<String>,
    pub value: Value,
}

impl Project {
    /// The messages of the project below `tresle.history.<project>.<suffix>`, oldest first.
    pub(super) async fn read_history(
        &self,
        suffix: &str,
    ) -> Result<Vec<HistoryMessage>, ServerError> {
        read_history(
            &self.context,
            format!("tresle.history.{}.{suffix}", self.id),
        )
        .await
    }
}

async fn read_history(
    context: &async_nats::jetstream::Context,
    filter: String,
) -> Result<Vec<HistoryMessage>, ServerError> {
    let stream = context
        .get_stream(HISTORY_STREAM)
        .await
        .map_err(ServerError::nats)?;
    let count: usize = stream
        .info_with_subjects(&filter)
        .await
        .map_err(ServerError::nats)?
        .map_ok(|(_, count)| count)
        .try_fold(0, |sum, count| async move { Ok(sum + count) })
        .await
        .map_err(ServerError::nats)?;
    if count == 0 {
        return Ok(Vec::new());
    }
    let mut messages = stream
        .create_consumer(OrderedConfig {
            filter_subject: filter,
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .map_err(ServerError::nats)?
        .messages()
        .await
        .map_err(ServerError::nats)?;

    let mut read = Vec::with_capacity(count);
    while read.len() < count {
        let Ok(next) = tokio::time::timeout(READ_WAIT, messages.next()).await else {
            break;
        };
        let Some(message) = next else {
            break;
        };
        let message = message.map_err(ServerError::nats)?;
        let pending = message.info().map(|info| info.pending).unwrap_or(0);
        if let Some(parsed) = parse(&message.subject, &message.payload) {
            read.push(parsed);
        }
        if pending == 0 {
            break;
        }
    }
    Ok(read)
}

// Subject: tresle.history.<project>.<run>.<execution> or tresle.history.<project>.<run>.event.<id>
fn parse(subject: &str, payload: &[u8]) -> Option<HistoryMessage> {
    let mut parts = subject.split('.').skip(2);
    let project_id = parts.next()?.to_owned();
    let run_id = parts.next()?.to_owned();
    let key = parts.next()?;
    let value = serde_json::from_slice(payload).ok()?;
    Some(HistoryMessage {
        project_id,
        run_id,
        execution_id: (key != "event").then(|| key.to_owned()),
        value,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_subject_gives_the_project_the_run_and_the_execution() {
        let receipt = parse("tresle.history.billing.run-1.0", b"{}").unwrap();
        assert_eq!(receipt.project_id, "billing");
        assert_eq!(receipt.run_id, "run-1");
        assert_eq!(receipt.execution_id.as_deref(), Some("0"));

        let event = parse(
            "tresle.history.billing.run-1.event.run-1:0:1:task_started",
            b"{}",
        )
        .unwrap();
        assert_eq!(event.execution_id, None);
    }
}
