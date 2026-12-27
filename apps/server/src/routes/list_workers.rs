use crate::{
    auth::Caller,
    http::ProjectErrors,
    runs::now_ms,
    state::{
        AppState,
        worker_presence::queries::{self, WorkerListResponse},
    },
};
use axum::{Json, extract::State, response::Response};

/// List workers
///
/// Returns the live workers, oldest first.
#[utoipa::path(
    get,
    path = "/api/workers",
    operation_id = "listWorkers",
    tag = "Workers",
    responses(
        (status = 200, description = "The live workers", body = WorkerListResponse),
        ProjectErrors,
    ),
)]
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
) -> Result<Json<WorkerListResponse>, Response> {
    let project_id = &caller.project()?.id;
    let workers = queries::list_workers(project_id, &app, now_ms()).await?;
    Ok(Json(workers))
}
