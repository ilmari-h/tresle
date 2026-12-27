mod step;
mod trigger;

use async_nats::jetstream;
use std::sync::Arc;
use tresle_results_store::{ProjectId, ResultsStore};

pub(crate) struct Project {
    pub id: ProjectId,
    pub client: async_nats::Client,
    pub context: jetstream::Context,
    pub store: Arc<dyn ResultsStore>,
    /// Unix seconds. The server rejects a project token minted before this time.
    pub tokens_valid_after: Option<u64>,
}

impl Project {
    pub(crate) fn new(
        id: ProjectId,
        client: async_nats::Client,
        store: Arc<dyn ResultsStore>,
        tokens_valid_after: Option<u64>,
    ) -> Self {
        Self {
            id,
            context: jetstream::new(client.clone()),
            client,
            store,
            tokens_valid_after,
        }
    }
}
