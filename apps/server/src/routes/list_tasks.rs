use crate::{
    auth::Caller,
    state::{AppState, task_registrations::queries},
};
use axum::{
    Json,
    extract::State,
    response::{IntoResponse, Response},
};

/// `GET /api/tasks`: the registered tasks, with their message and worker counts.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
) -> Result<Response, Response> {
    let project_id = &caller.project()?.id;
    let tasks = queries::list_task_registrations(project_id, &app).await?;
    Ok(Json(tasks).into_response())
}
