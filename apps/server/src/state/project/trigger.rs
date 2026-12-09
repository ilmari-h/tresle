use super::Project;
use tresle_worker::{Client, TriggerResult, WorkerError, api::TriggerRequest};

impl Project {
    /// Starts a run of a task or a workflow.
    pub(crate) async fn trigger(
        &self,
        request: TriggerRequest,
    ) -> Result<TriggerResult, WorkerError> {
        Client::from_connection(self.id.clone(), self.client.clone())
            .trigger_request(request)
            .await
    }
}
