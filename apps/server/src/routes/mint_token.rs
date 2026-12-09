use crate::{
    auth::Caller,
    http::error,
    state::{AppState, MintError},
};
use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::time::Duration;
use tresle_results_store::ProjectId;

const DEFAULT_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);

#[derive(Deserialize)]
pub(crate) struct MintRequest {
    project: String,
    /// For example `90d` or `12h`.
    ttl: Option<String>,
}

/// `POST /api/tokens`: an admin token mints a project token.
pub(crate) async fn handle(
    State(state): State<AppState>,
    caller: Caller,
    body: Result<Json<MintRequest>, JsonRejection>,
) -> Result<Response, Response> {
    caller.admin()?;
    let Json(request) = body.map_err(|rejection| {
        error(
            StatusCode::BAD_REQUEST,
            &format!("invalid request: {rejection}"),
        )
    })?;
    let unknown_project = || {
        error(
            StatusCode::BAD_REQUEST,
            &format!("the server has no project \"{}\"", request.project),
        )
    };
    let project = ProjectId::try_from(request.project.as_str()).map_err(|_| unknown_project())?;
    let ttl = match &request.ttl {
        Some(ttl) => humantime::parse_duration(ttl).map_err(|failure| {
            error(
                StatusCode::BAD_REQUEST,
                &format!("invalid ttl \"{ttl}\": {failure}"),
            )
        })?,
        None => DEFAULT_TTL,
    };
    match state.mint_token(project, ttl) {
        Ok(minted) => Ok(Json(minted).into_response()),
        Err(MintError::UnknownProject) => Err(unknown_project()),
        Err(MintError::Sign(failure)) => Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &failure.to_string(),
        )),
    }
}
