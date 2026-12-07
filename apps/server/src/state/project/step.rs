use super::Project;
use crate::ServerError;
use tresle_results_store::{ExecutionId, ResultKey, RunId, TaskResult};

impl Project {
    /// The stored result of one step. `None` if an ID is not valid or the store has no result.
    pub(crate) async fn step(
        &self,
        run_id: String,
        step: String,
    ) -> Result<Option<TaskResult>, ServerError> {
        let (Ok(run_id), Ok(execution_id)) = (RunId::try_from(run_id), ExecutionId::try_from(step))
        else {
            return Ok(None);
        };
        let key = ResultKey::new(self.id.clone(), run_id, execution_id);
        self.store
            .get(&key)
            .await
            .map_err(|error| ServerError::Worker(error.into()))
    }
}
