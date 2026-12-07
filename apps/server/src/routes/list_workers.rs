use crate::{auth::Caller, runs::now_ms};
use axum::{
    Json,
    response::{IntoResponse, Response},
};

/// `GET /api/workers`: the live workers.
pub(crate) async fn handle(caller: Caller) -> Result<Response, Response> {
    let project = caller.project()?;
    Ok(Json(project.workers(now_ms()).await?).into_response())
}
