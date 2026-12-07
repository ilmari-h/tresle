use crate::{auth::Caller, http::not_found, runs::now_ms};
use axum::{
    Json,
    extract::Path,
    response::{IntoResponse, Response},
};

/// `GET /api/runs/{run_id}`: reads the run for each request.
pub(crate) async fn handle(
    caller: Caller,
    Path(run_id): Path<String>,
) -> Result<Response, Response> {
    let project = caller.project()?;
    match project.run(&run_id, now_ms()).await? {
        Some(run) => Ok(Json(run).into_response()),
        None => Ok(not_found()),
    }
}
