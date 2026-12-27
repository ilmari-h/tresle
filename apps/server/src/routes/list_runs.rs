use crate::{
    auth::Caller,
    state::{AppState, history::queries},
};
use axum::{
    Json,
    extract::{Query, State},
    response::{IntoResponse, Response},
};
use serde::Deserialize;

const MAX_PAGE_SIZE: usize = 100;

#[derive(Deserialize)]
pub(crate) struct PageQuery {
    limit: Option<String>,
    cursor: Option<String>,
}

/// `GET /api/runs`: one page of the runs, newest first.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    Query(query): Query<PageQuery>,
) -> Result<Response, Response> {
    let project_id = &caller.project()?.id;
    let limit = query
        .limit
        .and_then(|limit| limit.parse::<usize>().ok())
        .filter(|limit| *limit > 0)
        .map_or(MAX_PAGE_SIZE, |limit| limit.min(MAX_PAGE_SIZE));
    let runs = queries::list_runs(project_id, &app, limit, query.cursor.as_deref()).await?;
    Ok(Json(runs).into_response())
}
