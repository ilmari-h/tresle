use crate::{
    auth::Caller,
    http::not_found,
    state::{AppState, history::queries},
};
use axum::{
    Json,
    extract::{Path, State},
    response::{IntoResponse, Response},
};

/// `GET /api/runs/{run_id}/steps/{step}`: the stored result of one step.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    Path((run_id, step)): Path<(String, String)>,
) -> Result<Response, Response> {
    let project_id = &caller.project()?.id;
    match queries::get_step(project_id, &app, run_id, step).await? {
        Some(result) => Ok(Json(result).into_response()),
        None => Ok(not_found()),
    }
}
