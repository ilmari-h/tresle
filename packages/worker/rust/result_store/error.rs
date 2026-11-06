#[derive(Debug, thiserror::Error)]
pub enum ResultsStoreError {
    #[error("invalid result key: {0}")]
    InvalidKey(String),
    #[error("result serialization failed: {0}")]
    Serialization(String),
    #[error("result store backend failed: {0}")]
    Backend(String),
}
