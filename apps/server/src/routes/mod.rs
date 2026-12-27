mod get_run;
mod get_step;
mod list_runs;
mod list_tasks;
mod list_workers;
mod mint_token;
mod trigger_run;
mod ws;

use crate::state::AppState;
use axum::{Router, routing::get};
use utoipa::{
    Modify, OpenApi,
    openapi::{
        self,
        security::{Http, HttpAuthScheme, SecurityScheme},
    },
};
use utoipa_axum::{router::OpenApiRouter, routes};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Tresle Server API",
        description = "Each request needs a token in the `Authorization: Bearer <token>` header. The token selects the project.",
    ),
    servers((url = "http://localhost:8765")),
    tags((name = "Runs"), (name = "Tasks"), (name = "Workers"), (name = "Tokens")),
    security(("token" = [])),
    modifiers(&BearerToken),
)]
struct ApiDoc;

struct BearerToken;

impl Modify for BearerToken {
    fn modify(&self, openapi: &mut openapi::OpenApi) {
        let scheme = SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer));
        openapi
            .components
            .get_or_insert_default()
            .add_security_scheme("token", scheme);
    }
}

fn documented_routes() -> OpenApiRouter<AppState> {
    OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(list_runs::handle, trigger_run::handle))
        .routes(routes!(get_run::handle))
        .routes(routes!(get_step::handle))
        .routes(routes!(list_tasks::handle))
        .routes(routes!(list_workers::handle))
        .routes(routes!(mint_token::handle))
}

/// The OpenAPI document of the `/api` routes.
pub(crate) fn openapi() -> openapi::OpenApi {
    documented_routes().into_openapi()
}

pub(crate) fn router(state: AppState) -> Router {
    Router::from(documented_routes())
        .route("/ws", get(ws::handle))
        .with_state(state)
}
