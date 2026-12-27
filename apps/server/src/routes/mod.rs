mod get_run;
mod get_step;
mod list_runs;
mod list_tasks;
mod list_workers;
mod mint_token;
mod trigger_run;
mod ws;

use crate::state::AppState;
use axum::{
    Router,
    routing::{get, post},
};

pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/tasks", get(list_tasks::handle))
        .route("/api/workers", get(list_workers::handle))
        .route("/api/tokens", post(mint_token::handle))
        .route(
            "/api/runs",
            get(list_runs::handle).post(trigger_run::handle),
        )
        .route("/api/runs/{run_id}", get(get_run::handle))
        .route("/api/runs/{run_id}/steps/{step}", get(get_step::handle))
        .route("/ws", get(ws::handle))
        .with_state(state)
}
