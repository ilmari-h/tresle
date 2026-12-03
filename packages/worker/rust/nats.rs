use crate::{
    config::{AuthConfig, ConnectionConfig, StreamMode},
    error::WorkerError,
    protocol::{ADVISORIES_STREAM, HISTORY_STREAM, RESULTS_STREAM, TASKS_STREAM, WORKFLOWS_STREAM},
};
use async_nats::jetstream::{
    self,
    stream::{Config as StreamConfig, RetentionPolicy, StorageType},
};
use std::time::Duration;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) async fn connect(config: &ConnectionConfig) -> Result<async_nats::Client, WorkerError> {
    let mut options = async_nats::ConnectOptions::new();
    if let Some(name) = &config.name {
        options = options.name(name);
    }
    if let Some(auth) = &config.auth {
        options = match auth {
            AuthConfig::Token { token } => options.token(token.clone()),
            AuthConfig::Userpass { username, password } => {
                options.user_and_password(username.clone(), password.clone())
            }
            AuthConfig::Credentials { path } => options
                .credentials_file(path)
                .await
                .map_err(WorkerError::nats)?,
        };
    }
    if let Some(tls) = &config.tls {
        options = options.require_tls(true);
        if let Some(ca) = &tls.ca_file {
            options = options.add_root_certificates(ca.clone());
        }
        if let (Some(cert), Some(key)) = (&tls.cert_file, &tls.key_file) {
            options = options.add_client_certificate(cert.clone(), key.clone());
        }
    }
    options
        .connect(config.servers.clone())
        .await
        .map_err(WorkerError::nats)
}

pub(crate) async fn ensure_streams(
    context: &jetstream::Context,
    mode: StreamMode,
    include_results: bool,
) -> Result<(), WorkerError> {
    let configs = [
        StreamConfig {
            name: TASKS_STREAM.into(),
            subjects: vec!["tresle.task.>".into()],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,
            duplicate_window: DAY,
            ..Default::default()
        },
        StreamConfig {
            name: HISTORY_STREAM.into(),
            subjects: vec!["tresle.history.>".into()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            max_age: DAY * 7,
            duplicate_window: DAY,
            ..Default::default()
        },
        StreamConfig {
            name: RESULTS_STREAM.into(),
            subjects: vec!["tresle.result.>".into()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            max_age: DAY * 8,
            duplicate_window: DAY,
            ..Default::default()
        },
        StreamConfig {
            name: WORKFLOWS_STREAM.into(),
            subjects: vec!["tresle.workflow.>".into()],
            retention: RetentionPolicy::Limits,
            storage: StorageType::File,
            ..Default::default()
        },
        StreamConfig {
            name: ADVISORIES_STREAM.into(),
            subjects: vec![format!(
                "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{TASKS_STREAM}.*"
            )],
            retention: RetentionPolicy::WorkQueue,
            storage: StorageType::File,
            max_age: DAY * 7,
            ..Default::default()
        },
    ];
    for config in configs {
        if !include_results && config.name == RESULTS_STREAM {
            continue;
        }
        let stream = match context.get_stream(&config.name).await {
            Ok(stream) => stream,
            Err(_error) if matches!(mode, StreamMode::Create) => context
                .create_stream(config.clone())
                .await
                .map_err(WorkerError::nats)?,
            Err(_) => {
                return Err(WorkerError::Config(format!(
                    "stream {} does not exist. Create it on the NATS server before you start tresle. To create it automatically in local development, set NODE_ENV=development.",
                    config.name
                )));
            }
        };
        let existing = &stream.cached_info().config;
        let missing = config
            .subjects
            .iter()
            .any(|subject| !existing.subjects.contains(subject));
        if existing.retention != config.retention || missing {
            return Err(WorkerError::Config(format!(
                "stream {} is not compatible with tresle",
                config.name
            )));
        }
    }
    Ok(())
}
