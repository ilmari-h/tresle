use crate::ServerError;
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use utoipa::{IntoResponses, ToSchema};

#[derive(Serialize, ToSchema)]
pub(crate) struct ErrorBody {
    error: String,
}

/// The errors of each route that needs a project token.
#[derive(IntoResponses)]
#[allow(dead_code)]
pub(crate) enum ProjectErrors {
    /// The token is missing, not valid, or expired.
    #[response(status = 401)]
    Unauthorized(#[to_schema] ErrorBody),
    /// The token is an admin token.
    #[response(status = 403)]
    Forbidden(#[to_schema] ErrorBody),
    /// NATS does not answer, or the server still loads the run history.
    #[response(status = 503)]
    Unavailable(#[to_schema] ErrorBody),
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        error(StatusCode::SERVICE_UNAVAILABLE, &self.to_string())
    }
}

impl From<ServerError> for Response {
    fn from(error: ServerError) -> Self {
        error.into_response()
    }
}

pub(crate) fn error(status: StatusCode, message: &str) -> Response {
    let error = message.to_owned();
    (status, Json(ErrorBody { error })).into_response()
}

pub(crate) fn not_found() -> Response {
    error(StatusCode::NOT_FOUND, "Run not found")
}
