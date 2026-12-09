use crate::{auth::Caller, http::not_found};
use axum::{
    Json,
    extract::Path,
    response::{IntoResponse, Response},
};

/// `GET /api/runs/{run_id}/steps/{step}`: the stored result of one step.
pub(crate) async fn handle(
    caller: Caller,
    Path((run_id, step)): Path<(String, String)>,
) -> Result<Response, Response> {
    let project = caller.project()?;
    match project.step(run_id, step).await? {
        Some(result) => Ok(Json(result).into_response()),
        None => Ok(not_found()),
    }
}
