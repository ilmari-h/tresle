use crate::{auth::Caller, state::AppState};
use axum::{
    extract::{Request, State},
    response::Response,
};

/// `GET /ws`: a WebSocket that sends each new run event of the project of the token.
pub(crate) async fn handle(
    State(app): State<AppState>,
    caller: Caller,
    request: Request,
) -> Result<Response, Response> {
    let project = caller.project()?;
    let updates = app.live.project(&project.id)?.subscribe();
    app.websockets
        .accept(request, updates, caller.token_lifetime())
}
