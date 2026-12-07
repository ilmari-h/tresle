pub use tresle_results_store::ErrorInfo;

#[derive(Debug, thiserror::Error)]
#[error("{info_message}")]
pub struct TaskError {
    pub info: ErrorInfo,
    pub non_retryable: bool,
    info_message: String,
}

impl TaskError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::named("Error", message, false)
    }
    pub fn non_retryable(message: impl Into<String>) -> Self {
        Self::named("NonRetryableError", message, true)
    }
    pub fn named(name: impl Into<String>, message: impl Into<String>, non_retryable: bool) -> Self {
        let message = message.into();
        Self {
            info: ErrorInfo {
                name: name.into(),
                message: message.clone(),
            },
            non_retryable,
            info_message: message,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("invalid worker configuration: {0}")]
    Config(String),
    #[error("invalid registration: {0}")]
    Registration(String),
    #[error("NATS error: {0}")]
    Nats(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("check-in failed: {0}")]
    CheckIn(String),
    #[error("API error: {0}")]
    Api(String),
    #[error(transparent)]
    ResultsStore(#[from] tresle_results_store::ResultsStoreError),
    #[error("task error: {0}")]
    Task(#[from] TaskError),
}

impl WorkerError {
    pub(crate) fn nats(error: impl std::fmt::Display) -> Self {
        Self::Nats(error.to_string())
    }
    pub(crate) fn protocol(error: impl std::fmt::Display) -> Self {
        Self::Protocol(error.to_string())
    }
}

impl From<tresle_results_store::checkin::CheckinError> for WorkerError {
    fn from(error: tresle_results_store::checkin::CheckinError) -> Self {
        use tresle_results_store::checkin::CheckinError;
        match error {
            CheckinError::Failed(message) => Self::CheckIn(message),
            CheckinError::Store(error) => Self::ResultsStore(error),
            CheckinError::Nats(message) => Self::Nats(message),
            CheckinError::Protocol(message) => Self::Protocol(message),
        }
    }
}
