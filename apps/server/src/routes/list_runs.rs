use crate::auth::Caller;
use axum::{
    Json,
    extract::Query,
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
    caller: Caller,
    Query(query): Query<PageQuery>,
) -> Result<Response, Response> {
    let project = caller.project()?;
    let limit = query
        .limit
        .and_then(|limit| limit.parse::<usize>().ok())
        .filter(|limit| *limit > 0)
        .map_or(MAX_PAGE_SIZE, |limit| limit.min(MAX_PAGE_SIZE));
    Ok(Json(project.runs(limit, query.cursor.as_deref()).await?).into_response())
}
