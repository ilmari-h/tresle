use crate::{
    auth::Caller,
    http::not_found,
    runs::now_ms,
    state::{AppState, history::queries},
};
use axum::{
    Json,
    extract::{Path, Query, State},
    response::{IntoResponse, Response},
};
use serde::Deserialize;

#[derive(Deserialize)]
pub(crate) struct RunQuery {
    outputs: Option<bool>,
}

/// `GET /api/runs/{run_id}`: the live state of the run, with its inputs and outputs.
/// `?outputs=false` leaves out the outputs of the completed tasks:
/// `GET /api/runs/{run_id}/steps/{step}` gives each output.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    Path(run_id): Path<String>,
    Query(query): Query<RunQuery>,
) -> Result<Response, Response> {
    let project_id = &caller.project()?.id;
    let outputs = query.outputs.unwrap_or(true);
    match queries::get_run(project_id, &app, &run_id, now_ms(), outputs).await? {
        Some(run) => Ok(Json(run).into_response()),
        None => Ok(not_found()),
    }
}
