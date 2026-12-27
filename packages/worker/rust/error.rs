pub use tresle_tasks::{ErrorInfo, TaskError};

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
    Task(TaskError),
}

impl WorkerError {
    pub(crate) fn nats(error: impl std::fmt::Display) -> Self {
        Self::Nats(error.to_string())
    }
    pub(crate) fn protocol(error: impl std::fmt::Display) -> Self {
        Self::Protocol(error.to_string())
    }
}

impl From<TaskError> for WorkerError {
    fn from(error: TaskError) -> Self {
        Self::Task(error)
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
