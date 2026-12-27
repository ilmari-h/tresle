use crate::{auth::Caller, http::error, state::AppState};
use axum::{
    Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use tresle_worker::{Client, RunId, WorkerError, api::TriggerRequest};

/// `POST /api/runs`: triggers a task or a workflow and returns its run ID.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    body: Result<Json<TriggerRequest>, JsonRejection>,
) -> Result<Response, Response> {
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
            Ok(Json(result).into_response())
        }
        Err(failure @ WorkerError::Registration(_)) => {
            Err(error(StatusCode::BAD_REQUEST, &failure.to_string()))
        }
        Err(failure) => Err(error(StatusCode::SERVICE_UNAVAILABLE, &failure.to_string())),
    }
}
