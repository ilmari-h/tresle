use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Duration};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AuthConfig {
    Token { token: String },
    Userpass { username: String, password: String },
    Credentials { path: PathBuf },
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TlsConfig {
    pub ca_file: Option<PathBuf>,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExponentialBackoff {
    #[serde(default = "default_pull_initial")]
    pub initial_ms: u64,
    #[serde(default = "default_factor")]
    pub factor: f64,
    #[serde(default = "default_pull_max")]
    pub max_ms: u64,
}

impl Default for ExponentialBackoff {
    fn default() -> Self {
        Self {
            initial_ms: default_pull_initial(),
            factor: default_factor(),
            max_ms: default_pull_max(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum PullBackoff {
    Exponential(ExponentialBackoff),
    Schedule(Vec<u64>),
}

impl Default for PullBackoff {
    fn default() -> Self {
        Self::Exponential(ExponentialBackoff::default())
    }
}

impl PullBackoff {
    pub(crate) fn validate(&self) -> Result<(), String> {
        match self {
            Self::Schedule(values) if values.is_empty() => {
                Err("pullBackoff: the schedule must have at least one entry".into())
            }
            Self::Exponential(v) if v.initial_ms == 0 => {
                Err("pullBackoff.initialMs must be > 0".into())
            }
            Self::Exponential(v) if v.factor < 1.0 || !v.factor.is_finite() => {
                Err("pullBackoff.factor must be finite and >= 1".into())
            }
            Self::Exponential(v) if v.max_ms < v.initial_ms => {
                Err("pullBackoff.maxMs must be >= initialMs".into())
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn delay(&self, failures: u32) -> Duration {
        let ms = match self {
            Self::Schedule(values) => {
                values[(failures as usize).saturating_sub(1).min(values.len() - 1)]
            }
            Self::Exponential(v) => {
                let value = v.initial_ms as f64 * v.factor.powi(failures.saturating_sub(1) as i32);
                value.min(v.max_ms as f64) as u64
            }
        };
        Duration::from_millis(ms)
    }
}

/// The NATS connection and stream settings. The client and the worker use them.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionConfig {
    #[serde(default = "default_servers")]
    pub servers: Vec<String>,
    pub name: Option<String>,
    pub auth: Option<AuthConfig>,
    pub tls: Option<TlsConfig>,
    pub stream_mode: Option<StreamMode>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerConfig {
    /// The maximum duration of each task attempt. A task can set only a shorter timeout.
    /// Default: `u64::MAX`, no limit in practice.
    #[serde(default = "default_global_task_timeout")]
    pub global_task_timeout_ms: u64,
    #[serde(default = "default_ack_wait")]
    pub ack_wait_ms: u64,
    #[serde(default)]
    pub pull_backoff: PullBackoff,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum StreamMode {
    Create,
    Require,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            servers: default_servers(),
            name: None,
            auth: None,
            tls: None,
            stream_mode: None,
        }
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            global_task_timeout_ms: default_global_task_timeout(),
            ack_wait_ms: default_ack_wait(),
            pull_backoff: PullBackoff::default(),
        }
    }
}

impl WorkerConfig {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if self.global_task_timeout_ms == 0 {
            return Err("globalTaskTimeoutMs must be at least 1".into());
        }
        if self.ack_wait_ms < 3 {
            return Err("ackWaitMs must be at least 3".into());
        }
        self.pull_backoff.validate()
    }
}

impl ConnectionConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.servers.is_empty() {
            return Err("servers must have at least one URL".into());
        }
        if let Some(tls) = &self.tls {
            if tls.cert_file.is_some() != tls.key_file.is_some() {
                return Err("tls.certFile and tls.keyFile must be set together".into());
            }
        }
        Ok(())
    }

    pub async fn connect(&self) -> Result<async_nats::Client, crate::WorkerError> {
        crate::nats::connect(self).await
    }

    pub(crate) fn stream_mode(&self) -> StreamMode {
        self.stream_mode
            .unwrap_or_else(|| match std::env::var("NODE_ENV").as_deref() {
                Ok("development" | "test") => StreamMode::Create,
                _ => StreamMode::Require,
            })
    }
}

const fn default_global_task_timeout() -> u64 {
    u64::MAX
}
const fn default_ack_wait() -> u64 {
    30_000
}
const fn default_pull_initial() -> u64 {
    500
}
const fn default_pull_max() -> u64 {
    30_000
}
const fn default_factor() -> f64 {
    2.0
}
fn default_servers() -> Vec<String> {
    vec!["nats://localhost:4222".into()]
}
