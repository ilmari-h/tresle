use crate::{
    auth::Caller,
    http::ProjectErrors,
    state::{
        AppState,
        task_registrations::queries::{self, TaskListResponse},
    },
};
use axum::{Json, extract::State, response::Response};

/// List tasks
///
/// Returns each registered task version, with its message and worker counts.
#[utoipa::path(
    get,
    path = "/api/tasks",
    operation_id = "listTasks",
    tag = "Tasks",
    responses(
        (status = 200, description = "The registered tasks", body = TaskListResponse),
        ProjectErrors,
    ),
)]
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
) -> Result<Json<TaskListResponse>, Response> {
    let project_id = &caller.project()?.id;
    let tasks = queries::list_task_registrations(project_id, &app).await?;
    Ok(Json(tasks))
}
