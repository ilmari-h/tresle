use serde::{Deserialize, Serialize};
use std::{error::Error, fmt};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ErrorInfo {
    pub name: String,
    pub message: String,
}

#[derive(Debug)]
pub struct TaskError {
    pub info: ErrorInfo,
    pub non_retryable: bool,
}

impl TaskError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self::named("Error", message, false)
    }
    pub fn non_retryable(message: impl Into<String>) -> Self {
        Self::named("NonRetryableError", message, true)
    }
    pub fn named(name: impl Into<String>, message: impl Into<String>, non_retryable: bool) -> Self {
        Self {
            info: ErrorInfo {
                name: name.into(),
                message: message.into(),
            },
            non_retryable,
        }
    }
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.info.message)
    }
}

impl<E> From<E> for TaskError
where
    E: Error + Send + Sync + 'static,
{
    fn from(error: E) -> Self {
        let mut message = error.to_string();
        let mut source = error.source();
        while let Some(cause) = source {
            let text = cause.to_string();
            // Some error types already include the text of their source.
            if !message.contains(&text) {
                message.push_str(": ");
                message.push_str(&text);
            }
            source = cause.source();
        }
        Self::retryable(message)
    }
}
