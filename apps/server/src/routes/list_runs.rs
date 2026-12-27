use crate::{
    auth::Caller,
    http::ProjectErrors,
    runs::RunListResponse,
    state::{AppState, history::queries},
};
use axum::{
    Json,
    extract::{Query, State},
    response::Response,
};
use serde::Deserialize;

const MAX_PAGE_SIZE: usize = 100;

#[derive(Deserialize)]
pub(crate) struct PageQuery {
    limit: Option<String>,
    cursor: Option<String>,
}

/// List runs
///
/// Returns one page of the runs, newest first.
#[utoipa::path(
    get,
    path = "/api/runs",
    operation_id = "listRuns",
    tag = "Runs",
    params(
        ("limit" = Option<usize>, Query, description = "The most runs to return, up to 100. Default 100."),
        ("cursor" = Option<String>, Query, description = "The `nextCursor` of the previous page"),
    ),
    responses(
        (status = 200, description = "One page of the runs", body = RunListResponse),
        ProjectErrors,
    ),
)]
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    Query(query): Query<PageQuery>,
) -> Result<Json<RunListResponse>, Response> {
    let project_id = &caller.project()?.id;
    let limit = query
        .limit
        .and_then(|limit| limit.parse::<usize>().ok())
        .filter(|limit| *limit > 0)
        .map_or(MAX_PAGE_SIZE, |limit| limit.min(MAX_PAGE_SIZE));
    let runs = queries::list_runs(project_id, &app, limit, query.cursor.as_deref()).await?;
    Ok(Json(runs))
}
