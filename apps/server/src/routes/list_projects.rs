use crate::{
    http::{ApiError, AppState},
    projects::{ProjectListResponse, list_projects},
};
use axum::{Json, extract::State};

/// `GET /api/projects`
pub(crate) async fn handle(
    State(state): State<AppState>,
) -> Result<Json<ProjectListResponse>, ApiError> {
    Ok(Json(list_projects(&state.projects).await?))
}
