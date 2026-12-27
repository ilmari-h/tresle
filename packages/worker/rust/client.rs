use crate::{
    ExecutionId, ProjectId, RunId, Triggerable,
    api::{IdempotencyRequest, TriggerRequest, TriggerTarget},
    config::ConnectionConfig,
    error::WorkerError,
    nats::{connect, ensure_streams},
    protocol,
    workflow_registry::NatsWorkflowRegistry,
};
use async_nats::jetstream::{self, message::PublishMessage, stream::LastRawMessageErrorKind};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tresle_results_store::{NatsResultsStore, ResultKey, ResultsStore, TaskResult};

/// Triggers and reads the runs of one project, over NATS or over the API of the tresle server.
pub struct Client {
    project: ProjectId,
    backend: Backend,
}

enum Backend {
    Nats(Box<NatsBackend>),
    #[cfg(feature = "api")]
    Api(ApiBackend),
}

struct NatsBackend {
    connection: async_nats::Client,
    jetstream: jetstream::Context,
    results_store: Arc<dyn ResultsStore>,
    workflow_registry: NatsWorkflowRegistry,
}

#[cfg(feature = "api")]
struct ApiBackend {
    http: reqwest::Client,
    url: String,
    token: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct TriggerResult {
    pub run_id: String,
    /// False if a live idempotency key gave an existing run.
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
        ensure_streams(&jetstream, config.stream_mode()).await?;
        Ok(Self::from_connection(project, connection))
    }

    /// A client on a NATS connection that is already open. Does not check the streams.
    #[doc(hidden)]
    pub fn from_connection(project: ProjectId, connection: async_nats::Client) -> Self {
        let jetstream = jetstream::new(connection.clone());
        Self {
            project,
            backend: Backend::Nats(Box::new(NatsBackend {
                results_store: Arc::new(NatsResultsStore::new(jetstream.clone())),
                workflow_registry: NatsWorkflowRegistry::new(jetstream.clone()),
                connection,
                jetstream,
            })),
        }
    }

    /// A client that calls the API of the tresle server at `url`. The project comes from the
    /// project token.
    #[cfg(feature = "api")]
    pub fn connect_api(url: &str, token: &str) -> Result<Self, WorkerError> {
        use base64::Engine;
        let invalid = || WorkerError::Config("the token is not a project token".into());
        let payload = token.split('.').nth(1).ok_or_else(invalid)?;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload.trim_end_matches('='))
            .map_err(|_| invalid())?;
        let claims: serde_json::Value = serde_json::from_slice(&payload).map_err(|_| invalid())?;
        if claims["role"] != "project" {
            return Err(invalid());
        }
        let project = claims["project"]
            .as_str()
            .ok_or_else(invalid)?
            .parse::<ProjectId>()
            .map_err(|_| invalid())?;
        Ok(Self {
            project,
            backend: Backend::Api(ApiBackend {
                http: reqwest::Client::new(),
                url: url.trim_end_matches('/').to_owned(),
                token: token.to_owned(),
            }),
        })
    }

    /// A workflow trigger fails when no worker registered this version of the workflow.
    pub async fn trigger<I: Serialize>(
        &self,
        target: &impl Triggerable<I>,
        input: I,
    ) -> Result<TriggerResult, WorkerError> {
        let idempotency = target
            .idempotency(&input)
            .map(|idempotency| IdempotencyRequest {
                key: idempotency.key,
                ttl_ms: idempotency.ttl.as_millis() as u64,
            });
        let target = match target.workflow() {
            Some((id, version)) => TriggerTarget::Workflow { id, version },
            None => {
                let (id, version) = target
                    .first_task()
                    .ok_or_else(|| WorkerError::Registration("a workflow has no tasks".into()))?;
                TriggerTarget::Task { id, version }
            }
        };
        let input = serde_json::to_value(input).map_err(WorkerError::protocol)?;
        self.trigger_request(TriggerRequest {
            target,
            input,
            idempotency,
        })
        .await
    }

    #[doc(hidden)]
    pub async fn trigger_request(
        &self,
        request: TriggerRequest,
    ) -> Result<TriggerResult, WorkerError> {
        match &self.backend {
            Backend::Nats(nats) => nats.trigger(&self.project, request).await,
            #[cfg(feature = "api")]
            Backend::Api(api) => api
                .send(
                    api.http
                        .post(format!("{}/api/runs", api.url))
                        .json(&request),
                )
                .await?
                .ok_or_else(|| WorkerError::Api(format!("project \"{}\" not found", self.project))),
        }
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
        match &self.backend {
            Backend::Nats(nats) => {
                let key =
                    ResultKey::new(self.project.clone(), run_id.clone(), execution_id.clone());
                nats.results_store.get(&key).await.map_err(Into::into)
            }
            #[cfg(feature = "api")]
            Backend::Api(api) => {
                api.send(api.http.get(format!(
                    "{}/api/runs/{run_id}/steps/{execution_id}",
                    api.url
                )))
                .await
            }
        }
    }

    /// Reads results from `results_store`. Default: `NatsResultsStore` on the connection of the
    /// client. No effect in API mode, where the server reads the results.
    #[allow(irrefutable_let_patterns)]
    pub fn with_result_store(mut self, results_store: Arc<dyn ResultsStore>) -> Self {
        if let Backend::Nats(nats) = &mut self.backend {
            nats.results_store = results_store;
        }
        self
    }

    pub fn project(&self) -> &ProjectId {
        &self.project
    }

    pub async fn close(&self) -> Result<(), WorkerError> {
        match &self.backend {
            Backend::Nats(nats) => nats.connection.drain().await.map_err(WorkerError::nats),
            #[cfg(feature = "api")]
            Backend::Api(_) => Ok(()),
        }
    }
}

impl NatsBackend {
    async fn trigger(
        &self,
        project: &ProjectId,
        request: TriggerRequest,
    ) -> Result<TriggerResult, WorkerError> {
        let (first, first_version, workflow) = match &request.target {
            TriggerTarget::Task { id, version } => (id.clone(), *version, None),
            TriggerTarget::Workflow { id, version } => {
                let definition = self
                    .workflow_registry
                    .get(project, id, version)
                    .await?
                    .ok_or_else(|| {
                        WorkerError::Registration(format!(
                            "workflow \"{id}\" version {version} is not registered by any worker"
                        ))
                    })?;
                let first = definition
                    .steps
                    .first()
                    .ok_or_else(|| WorkerError::Registration("a workflow has no tasks".into()))?;
                (
                    first.task_id.clone(),
                    first.task_version,
                    Some((id, version)),
                )
            }
        };
        let (run_id, new_run) = match &request.idempotency {
            Some(idempotency) => {
                let target_id = match &workflow {
                    Some((workflow_id, _)) => workflow_id.as_str(),
                    None => first.as_str(),
                };
                let ttl = Duration::from_millis(idempotency.ttl_ms);
                self.claim_run_id(project, target_id, ttl, &idempotency.key)
                    .await?
            }
            None => (RunId::generate(), true),
        };
        let payload = Bytes::from(
            serde_json::to_vec(&json!({ "input": request.input }))
                .map_err(WorkerError::protocol)?,
        );
        let publish = PublishMessage::build()
            .payload(payload)
            .headers(protocol::trigger_headers(&run_id, workflow))
            .message_id(protocol::step_message_id(project, &run_id, 0));
        let ack = self
            .jetstream
            .send_publish(
                protocol::task_subject(project, &first, first_version),
                publish,
            )
            .await
            .map_err(WorkerError::nats)?
            .await
            .map_err(WorkerError::nats)?;
        Ok(TriggerResult {
            run_id: run_id.to_string(),
            enqueued: new_run && !ack.duplicate,
        })
    }

    /// The run ID of the idempotency key: a new random one if this call writes the key, else the
    /// existing one. The bool is true for a new run ID.
    async fn claim_run_id(
        &self,
        project: &ProjectId,
        target: &str,
        ttl: Duration,
        key: &str,
    ) -> Result<(RunId, bool), WorkerError> {
        let subject = protocol::idempotency_subject(project, target, key);
        let candidate = RunId::generate();
        let publish = PublishMessage::build()
            .payload(Bytes::from(candidate.to_string()))
            .expected_last_subject_sequence(0)
            .ttl(Duration::from_secs(ttl.as_secs_f64().ceil().max(1.0) as u64));
        let claim_error = match self.jetstream.send_publish(subject.clone(), publish).await {
            Ok(ack) => match ack.await {
                Ok(_) => return Ok((candidate, true)),
                Err(error) => error.to_string(),
            },
            Err(error) => error.to_string(),
        };
        let stream = self
            .jetstream
            .get_stream(protocol::IDEMPOTENCY_STREAM)
            .await
            .map_err(WorkerError::nats)?;
        match stream.get_last_raw_message_by_subject(&subject).await {
            Ok(message) => {
                let run_id = std::str::from_utf8(&message.payload)
                    .map_err(WorkerError::protocol)?
                    .parse::<RunId>()
                    .map_err(WorkerError::protocol)?;
                Ok((run_id, false))
            }
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => {
                Err(WorkerError::Nats(claim_error))
            }
            Err(error) => Err(WorkerError::nats(error)),
        }
    }
}

#[cfg(feature = "api")]
impl ApiBackend {
    /// `None` for a 404 response.
    async fn send<T: serde::de::DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<Option<T>, WorkerError> {
        let response = request
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|error| WorkerError::Api(format!("cannot reach {}: {error}", self.url)))?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let body: serde_json::Value = response.json().await.unwrap_or_default();
            let message = body["error"].as_str().unwrap_or("no error message");
            return Err(WorkerError::Api(format!("{status}: {message}")));
        }
        response
            .json()
            .await
            .map(Some)
            .map_err(|error| WorkerError::Api(format!("invalid response: {error}")))
    }
}
