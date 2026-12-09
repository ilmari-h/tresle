use crate::auth::Caller;
use axum::{
    Json,
    response::{IntoResponse, Response},
};

/// `GET /api/tasks`: the queue of each task version.
pub(crate) async fn handle(caller: Caller) -> Result<Response, Response> {
    let project = caller.project()?;
    Ok(Json(project.tasks().await?).into_response())
}
