use crate::{
    auth::Caller,
    http::{ErrorBody, error},
    state::{AppState, MintError, MintedToken},
};
use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::Response,
};
use serde::Deserialize;
use std::time::Duration;
use tresle_results_store::ProjectId;
use utoipa::ToSchema;

const DEFAULT_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);

#[derive(Deserialize, ToSchema)]
pub(crate) struct MintRequest {
    project: String,
    /// For example `90d` or `12h`. Default `90d`.
    ttl: Option<String>,
}

/// Create a project token
///
/// Needs an admin token.
#[utoipa::path(
    post,
    path = "/api/tokens",
    operation_id = "createToken",
    tag = "Tokens",
    request_body = MintRequest,
    responses(
        (status = 200, description = "The new token", body = MintedToken),
        (status = 400, description = "The body is not valid, or the project does not exist", body = ErrorBody),
        (status = 401, description = "The token is missing, not valid, or expired", body = ErrorBody),
        (status = 403, description = "The token is a project token", body = ErrorBody),
    ),
)]
pub(crate) async fn handle(
    State(state): State<AppState>,
    caller: Caller,
    body: Result<Json<MintRequest>, JsonRejection>,
) -> Result<Json<MintedToken>, Response> {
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
        Ok(minted) => Ok(Json(minted)),
        Err(MintError::UnknownProject) => Err(unknown_project()),
        Err(MintError::Sign(failure)) => Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            &failure.to_string(),
        )),
    }
}
