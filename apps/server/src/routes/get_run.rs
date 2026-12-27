use crate::{
    auth::Caller,
    http::{ErrorBody, ProjectErrors, not_found},
    runs::{RunDetail, now_ms},
    state::{AppState, history::queries},
};
use axum::{
    Json,
    extract::{Path, Query, State},
    response::Response,
};
use serde::Deserialize;

#[derive(Deserialize)]
pub(crate) struct RunQuery {
    outputs: Option<bool>,
}

/// Get a run
///
/// Returns one run, with its tasks and nested workflows.
#[utoipa::path(
    get,
    path = "/api/runs/{run_id}",
    operation_id = "getRun",
    tag = "Runs",
    params(
        ("run_id" = String, Path, description = "The run ID"),
        ("outputs" = Option<bool>, Query, description = "False leaves out the outputs of the completed tasks. Default true."),
    ),
    responses(
        (status = 200, description = "The run", body = RunDetail),
        (status = 404, description = "The run does not exist", body = ErrorBody),
        ProjectErrors,
    ),
)]
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    Path(run_id): Path<String>,
    Query(query): Query<RunQuery>,
) -> Result<Json<RunDetail>, Response> {
    let project_id = &caller.project()?.id;
    let outputs = query.outputs.unwrap_or(true);
    match queries::get_run(project_id, &app, &run_id, now_ms(), outputs).await? {
        Some(run) => Ok(Json(run)),
        None => Err(not_found()),
    }
}
