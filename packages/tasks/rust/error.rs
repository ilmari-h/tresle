use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ErrorInfo {
    pub name: String,
    pub message: String,
}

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
