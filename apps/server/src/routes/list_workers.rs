use crate::{
    http::{ApiError, AppState},
    runs::now_ms,
    workers::{WorkerListResponse, list_workers},
};
use axum::{Json, extract::State};

/// `GET /api/workers`
pub(crate) async fn handle(
    State(state): State<AppState>,
) -> Result<Json<WorkerListResponse>, ApiError> {
    Ok(Json(list_workers(&state.projects, now_ms()).await?))
}
