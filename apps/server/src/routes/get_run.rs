use crate::{auth::Caller, http::not_found, runs::now_ms};
use axum::{
    Json,
    extract::{Path, Query},
    response::{IntoResponse, Response},
};
use serde::Deserialize;

#[derive(Deserialize)]
pub(crate) struct RunQuery {
    outputs: Option<bool>,
}

/// `GET /api/runs/{run_id}`: reads the run for each request. `?outputs=false` leaves out the
/// outputs of the completed tasks: `GET /api/runs/{run_id}/steps/{step}` gives each output.
pub(crate) async fn handle(
    caller: Caller,
    Path(run_id): Path<String>,
    Query(query): Query<RunQuery>,
) -> Result<Response, Response> {
    let project = caller.project()?;
    match project
        .run(&run_id, now_ms(), query.outputs.unwrap_or(true))
        .await?
    {
        Some(run) => Ok(Json(run).into_response()),
        None => Ok(not_found()),
    }
}
