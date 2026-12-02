use crate::{
    ExecutionId, ProjectId, ResultKey, ResultsStore, ResultsStoreError, RunId, TaskOutcome,
    TaskResult,
};
use async_nats::client::RequestErrorKind;
use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, thiserror::Error)]
pub enum CheckinError {
    #[error("{0}")]
    Failed(String),
    #[error(transparent)]
    Store(#[from] ResultsStoreError),
    #[error("NATS error: {0}")]
    Nats(String),
    #[error("protocol error: {0}")]
    Protocol(String),
}

impl CheckinError {
    fn nats(error: impl std::fmt::Display) -> Self {
        Self::Nats(error.to_string())
    }
    fn protocol(error: impl std::fmt::Display) -> Self {
        Self::Protocol(error.to_string())
    }
}

/// All replicas of the tresle server share this queue group.
pub const CHECKIN_QUEUE: &str = "tresle-server";

pub fn checkin_subject(project: &ProjectId) -> String {
    format!("tresle.control.{project}.checkin")
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase")]
enum Request {
    /// The worker wrote a probe with `nonce` to its result store.
    Begin { nonce: String },
    /// The worker read the probe of the server. The server deletes that probe.
    Finish { server_nonce: String },
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(
    tag = "status",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum Reply {
    /// The server read the probe of the worker and wrote its own probe with `server_nonce`.
    Proof {
        server_nonce: String,
    },
    Rejected {
        reason: String,
    },
    Done,
}

fn probe_key(project: &ProjectId, nonce: &str) -> Result<ResultKey, CheckinError> {
    let run_id =
        RunId::try_from(format!("tresle-checkin-{nonce}")).map_err(CheckinError::protocol)?;
    Ok(ResultKey::new(
        project.clone(),
        run_id,
        ExecutionId::for_step(0),
    ))
}

fn probe(nonce: &str) -> TaskResult {
    TaskResult {
        input: json!({ "checkin": nonce }),
        outcome: TaskOutcome::Completed {
            output: Value::Null,
        },
        attempt: 0,
        at: chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        node: None,
    }
}

async fn holds_probe(
    store: &dyn ResultsStore,
    project: &ProjectId,
    nonce: &str,
) -> Result<bool, CheckinError> {
    let stored = store.get(&probe_key(project, nonce)?).await?;
    Ok(stored.is_some_and(|result| result.input["checkin"] == nonce))
}

async fn request(
    client: &async_nats::Client,
    project: &ProjectId,
    request: &Request,
) -> Result<Reply, CheckinError> {
    let payload = Bytes::from(serde_json::to_vec(request).map_err(CheckinError::protocol)?);
    let message = client
        .request(checkin_subject(project), payload)
        .await
        .map_err(|error| match error.kind() {
            RequestErrorKind::NoResponders => CheckinError::Failed(format!(
                "no tresle server serves project \"{project}\" on this NATS connection"
            )),
            RequestErrorKind::TimedOut => CheckinError::Failed(format!(
                "the tresle server did not answer the check-in of project \"{project}\""
            )),
            _ => CheckinError::nats(error),
        })?;
    serde_json::from_slice(&message.payload).map_err(CheckinError::protocol)
}

/// Proves that the tresle server serves `project` on the NATS account of `client`, and that the
/// server and this worker read and write the same result store.
pub async fn check_in(
    client: &async_nats::Client,
    project: &ProjectId,
    store: &dyn ResultsStore,
) -> Result<(), CheckinError> {
    let nonce = nanoid::nanoid!();
    let own_key = probe_key(project, &nonce)?;
    store.put_if_absent(&own_key, probe(&nonce)).await?;
    let reply = request(client, project, &Request::Begin { nonce }).await;
    let read_back = match reply {
        Ok(Reply::Proof { server_nonce }) => {
            let read = holds_probe(store, project, &server_nonce).await;
            let finish = request(client, project, &Request::Finish { server_nonce }).await;
            read.and_then(|read| finish.map(|_| read))
        }
        Ok(Reply::Rejected { reason }) => Err(CheckinError::Failed(format!(
            "the tresle server rejected project \"{project}\": {reason}"
        ))),
        Ok(Reply::Done) => Err(CheckinError::protocol("unexpected check-in reply")),
        Err(error) => Err(error),
    };
    let deleted = store.delete(&own_key).await;
    if !read_back? {
        return Err(CheckinError::Failed(format!(
            "project \"{project}\" uses a different result store than the tresle server"
        )));
    }
    deleted.map_err(Into::into)
}

/// A check-in subscription of one project. It receives requests from the return of `subscribe`.
pub struct CheckinResponder {
    client: async_nats::Client,
    project: ProjectId,
    store: Arc<dyn ResultsStore>,
    requests: async_nats::Subscriber,
}

impl CheckinResponder {
    pub async fn subscribe(
        client: async_nats::Client,
        project: ProjectId,
        store: Arc<dyn ResultsStore>,
    ) -> Result<Self, CheckinError> {
        let requests = client
            .queue_subscribe(checkin_subject(&project), CHECKIN_QUEUE.into())
            .await
            .map_err(CheckinError::nats)?;
        client.flush().await.map_err(CheckinError::nats)?;
        Ok(Self {
            client,
            project,
            store,
            requests,
        })
    }

    /// Returns `Ok` only after `stop` is cancelled.
    pub async fn run(mut self, stop: CancellationToken) -> Result<(), CheckinError> {
        loop {
            let message = tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                message = self.requests.next() => match message {
                    Some(message) => message,
                    None => {
                        return Err(CheckinError::Nats(format!(
                            "the check-in subscription of project \"{}\" closed",
                            self.project
                        )));
                    }
                },
            };
            let Some(reply_to) = message.reply else {
                continue;
            };
            let reply = match serde_json::from_slice::<Request>(&message.payload) {
                Ok(request) => answer(&self.project, self.store.as_ref(), request)
                    .await
                    .unwrap_or_else(|error| Reply::Rejected {
                        reason: error.to_string(),
                    }),
                Err(error) => Reply::Rejected {
                    reason: format!("invalid check-in request: {error}"),
                },
            };
            let payload = match serde_json::to_vec(&reply) {
                Ok(payload) => Bytes::from(payload),
                Err(error) => {
                    tracing::error!(
                        "project {}: cannot encode the check-in reply: {error}",
                        self.project
                    );
                    continue;
                }
            };
            if let Err(error) = self.client.publish(reply_to, payload).await {
                tracing::warn!(
                    "project {}: cannot publish the check-in reply: {error}",
                    self.project
                );
            }
        }
    }
}

async fn answer(
    project: &ProjectId,
    store: &dyn ResultsStore,
    request: Request,
) -> Result<Reply, CheckinError> {
    match request {
        Request::Begin { nonce } => {
            if !holds_probe(store, project, &nonce).await? {
                return Ok(Reply::Rejected {
                    reason:
                        "the result store of the server does not contain the probe of the worker"
                            .into(),
                });
            }
            let server_nonce = nanoid::nanoid!();
            store
                .put_if_absent(&probe_key(project, &server_nonce)?, probe(&server_nonce))
                .await?;
            Ok(Reply::Proof { server_nonce })
        }
        Request::Finish { server_nonce } => {
            store.delete(&probe_key(project, &server_nonce)?).await?;
            Ok(Reply::Done)
        }
    }
}
