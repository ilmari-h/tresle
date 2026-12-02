use crate::{
    http::{ApiError, AppState, not_found},
    run_detail::read_run,
    runs,
};
use axum::{
    Json,
    extract::{Path, State},
    response::{IntoResponse, Response},
};

/// `GET /api/runs/{project_id}/{run_id}/status`: the run with durations.
pub(crate) async fn handle(
    State(state): State<AppState>,
    Path((project_id, run_id)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    Ok(
        match read_run(&state.projects, &project_id, &run_id).await? {
            Some(run) => Json(runs::add_duration(run, runs::now_ms())).into_response(),
            None => not_found(),
        },
    )
}
