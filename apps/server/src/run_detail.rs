use crate::{
    Projects, ServerError, history,
    runs::{self, RunDetail, RunMessage},
};
use tresle_worker::{ExecutionId, ProjectId, ResultKey, RunId};

/// `None` if an ID is not valid, the server has no such project, or the run has no message.
pub(crate) async fn read_run(
    projects: &Projects,
    project_id: &str,
    run_id: &str,
) -> Result<Option<RunDetail>, ServerError> {
    // The IDs go into a subject filter, so "." "*" and ">" must not get through.
    let (Ok(project_id), Ok(run_id)) = (ProjectId::try_from(project_id), RunId::try_from(run_id))
    else {
        return Ok(None);
    };
    let Some(project) = projects.get(&project_id) else {
        return Ok(None);
    };
    let filter = format!("tresle.history.{project_id}.{run_id}.>");
    let messages = history::read_history(&project.context, filter).await?;

    let mut resolved = Vec::with_capacity(messages.len());
    for message in messages {
        if runs::is_event(&message.value) {
            if let Some(event) = runs::parse_event(message.value) {
                resolved.push(RunMessage::Event(event));
            }
            continue;
        }
        let execution_id = message
            .execution_id
            .ok_or_else(|| ServerError::Config("this receipt has no execution ID".into()))
            .and_then(|id| {
                ExecutionId::try_from(id).map_err(|error| ServerError::Config(error.to_string()))
            })?;
        let key = ResultKey::new(project_id.clone(), run_id.clone(), execution_id);
        let result = project
            .store
            .get(&key)
            .await
            .map_err(|error| ServerError::Worker(error.into()))?
            .ok_or_else(|| ServerError::Config("this receipt has no result".into()))?;
        resolved.push(RunMessage::Result(result));
    }
    if resolved.is_empty() {
        return Ok(None);
    }
    Ok(Some(runs::build_run_detail(
        project_id.as_str(),
        run_id.as_str(),
        &resolved,
    )))
}
