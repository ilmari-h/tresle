#[derive(Debug, thiserror::Error)]
pub enum ResultsStoreError {
    #[error("result serialization failed: {0}")]
    Serialization(String),
    #[error("result store backend failed: {0}")]
    Backend(String),
}
