pub(crate) mod history;
mod presence;
mod queue;
mod runs;
mod step;
pub(crate) mod tasks;
mod trigger;
pub(crate) mod workers;

use runs::RunList;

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
    run_list: RunList,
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
            run_list: RunList::default(),
        }
    }
}
