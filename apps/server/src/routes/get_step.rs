use crate::{
    auth::Caller,
    http::{ErrorBody, ProjectErrors, not_found},
    state::{AppState, history::queries},
};
use axum::{
    Json,
    extract::{Path, State},
    response::Response,
};
use tresle_worker::TaskResult;

/// Get a step result
///
/// Returns the stored result of one step. It has an `output` if its `status` is `completed`, or an
/// `error` with a `name` and a `message` if its `status` is `failed`.
#[utoipa::path(
    get,
    path = "/api/runs/{run_id}/steps/{step}",
    operation_id = "getStep",
    tag = "Runs",
    params(
        ("run_id" = String, Path, description = "The run ID"),
        ("step" = u32, Path, description = "The step number, from 0"),
    ),
    responses(
        (status = 200, description = "The result of the step", body = TaskResult, examples(
            ("completed" = (summary = "Completed", value = json!({
                "status": "completed",
                "input": { "name": "Ada" },
                "output": { "message": "Hello, Ada" },
                "attempt": 1,
                "at": "2026-12-27T19:57:21.120Z",
            }))),
            ("failed" = (summary = "Failed", value = json!({
                "status": "failed",
                "input": { "name": "Ada" },
                "error": { "name": "Error", "message": "it broke" },
                "attempt": 5,
                "at": "2026-12-27T19:57:21.120Z",
            }))),
        )),
        (status = 404, description = "The step has no result", body = ErrorBody),
        ProjectErrors,
    ),
)]
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    Path((run_id, step)): Path<(String, String)>,
) -> Result<Json<TaskResult>, Response> {
    let project_id = &caller.project()?.id;
    match queries::get_step(project_id, &app, run_id, step).await? {
        Some(result) => Ok(Json(result)),
        None => Err(not_found()),
    }
}
