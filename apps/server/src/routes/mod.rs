mod get_run;
mod get_run_status;
mod list_projects;
mod list_runs;
mod list_workers;

use crate::http::AppState;
use axum::{Router, routing::get};

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/projects", get(list_projects::handle))
        .route("/api/runs", get(list_runs::handle))
        .route("/api/workers", get(list_workers::handle))
        .route("/api/runs/{project_id}/{run_id}", get(get_run::handle))
        .route(
            "/api/runs/{project_id}/{run_id}/status",
            get(get_run_status::handle),
        )
        .with_state(state)
}
