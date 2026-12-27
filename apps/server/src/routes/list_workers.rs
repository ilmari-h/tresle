use crate::{
    auth::Caller,
    runs::now_ms,
    state::{AppState, worker_presence::queries},
};
use axum::{
    Json,
    extract::State,
    response::{IntoResponse, Response},
};

/// `GET /api/workers`: the live workers.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
) -> Result<Response, Response> {
    let project_id = &caller.project()?.id;
    let workers = queries::list_workers(project_id, &app, now_ms()).await?;
    Ok(Json(workers).into_response())
}
