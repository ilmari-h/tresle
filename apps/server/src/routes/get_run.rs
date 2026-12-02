use crate::{
    http::{ApiError, AppState, not_found},
    run_detail::read_run,
};
use axum::{
    Json,
    extract::{Path, State},
    response::{IntoResponse, Response},
};

/// `GET /api/runs/{project_id}/{run_id}`: reads the run for each request.
pub(crate) async fn handle(
    State(state): State<AppState>,
    Path((project_id, run_id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    Ok(
        match read_run(&state.projects, &project_id, &run_id).await? {
            Some(run) => Json(run).into_response(),
            None => not_found(),
        },
    )
}
