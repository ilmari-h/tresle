use crate::{
    auth::Caller,
    http::{ErrorBody, ProjectErrors, error},
    state::AppState,
};
use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::Response,
};
use tresle_worker::{Client, RunId, TriggerResult, WorkerError, api::TriggerRequest};

/// Trigger a run
///
/// Starts the `task` or the `workflow` in the body. Each has an `id` and a `version`.
#[utoipa::path(
    post,
    path = "/api/runs",
    operation_id = "triggerRun",
    tag = "Runs",
    request_body(
        content = TriggerRequest,
        examples(
            ("task" = (summary = "Task", value = json!({
                "task": { "id": "greet", "version": 1 },
                "input": { "name": "Ada" },
            }))),
            ("workflow" = (summary = "Workflow", value = json!({
                "workflow": { "id": "fulfill-order", "version": "3f1c0a9e5b7d2c41" },
                "input": { "orderId": "order-1042" },
                "idempotency": { "key": "order-1042", "ttlMs": 86400000 },
            }))),
        ),
    ),
    responses(
        (status = 200, description = "The run ID", body = TriggerResult),
        (status = 400, description = "The body is not valid, or no worker registered the workflow version", body = ErrorBody),
        ProjectErrors,
    ),
)]
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    body: Result<Json<TriggerRequest>, JsonRejection>,
) -> Result<Json<TriggerResult>, Response> {
    let project = caller.project()?;
    let Json(request) = body.map_err(|rejection| {
        error(
            StatusCode::BAD_REQUEST,
            &format!("invalid trigger: {rejection}"),
        )
    })?;
    let client = Client::from_connection(project.id.clone(), project.nats_client.clone());
    match client.trigger_request(request).await {
        Ok(result) => {
            // A client can read the run directly after this response.
            if result.enqueued
                && let Ok(run_id) = RunId::try_from(result.run_id.as_str())
            {
                app.live.project(&project.id)?.wait_for_run(&run_id).await;
            }
            Ok(Json(result))
        }
        Err(failure @ WorkerError::Registration(_)) => {
            Err(error(StatusCode::BAD_REQUEST, &failure.to_string()))
        }
        Err(failure) => Err(error(StatusCode::SERVICE_UNAVAILABLE, &failure.to_string())),
    }
}
