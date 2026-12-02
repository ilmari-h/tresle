use crate::{
    http::{ApiError, AppState},
    run_list, runs,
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

/// `GET /api/runs`: one page of the cached run list.
pub(crate) async fn handle(
    State(state): State<AppState>,
    Query(query): Query<PageQuery>,
) -> Result<Response, ApiError> {
    let runs = run_list::current(&state.projects, &state.run_list).await?;
    let limit = query
        .limit
        .and_then(|limit| limit.parse::<usize>().ok())
        .filter(|limit| *limit > 0)
        .map_or(MAX_PAGE_SIZE, |limit| limit.min(MAX_PAGE_SIZE));
    Ok(Json(runs::page_of(&runs, limit, query.cursor.as_deref())).into_response())
}
