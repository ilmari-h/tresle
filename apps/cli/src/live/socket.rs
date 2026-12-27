use crate::api::Api;
use futures_util::StreamExt;
use serde_json::Value;
use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Error, Message, client::IntoClientRequest, http::HeaderValue},
};
use tresle_server::RunUpdate;

const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// The server sends a ping every 30 seconds.
const SILENCE_TIMEOUT: Duration = Duration::from_secs(75);

pub enum OpenError {
    /// The server answered with a 4xx status. A retry gives the same answer.
    Refused(String),
    Failed(String),
}

/// An open connection to `/ws`.
pub struct Socket(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Socket {
    pub async fn open(api: &Api) -> Result<Self, OpenError> {
        let refused = |error: &dyn std::fmt::Display| OpenError::Refused(error.to_string());
        let url = api.websocket_url();
        let mut request = url
            .as_str()
            .into_client_request()
            .map_err(|error| refused(&format!("{url}: {error}")))?;
        if let Some(token) = api.token() {
            let value = HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| refused(&"the token has invalid characters"))?;
            request.headers_mut().insert("Authorization", value);
        }
        match timeout(OPEN_TIMEOUT, tokio_tungstenite::connect_async(request)).await {
            Ok(Ok((socket, _))) => Ok(Self(socket)),
            Ok(Err(Error::Http(response))) => {
                let status = response.status();
                let body = response.body().as_deref().unwrap_or_default();
                let body: Value = serde_json::from_slice(body).unwrap_or_default();
                let message = body["error"].as_str().unwrap_or("no error message");
                let text = format!("{url}: {status}: {message}");
                Err(if status.is_client_error() {
                    OpenError::Refused(text)
                } else {
                    OpenError::Failed(text)
                })
            }
            Ok(Err(error)) => Err(OpenError::Failed(format!("cannot reach {url}: {error}"))),
            Err(_) => Err(OpenError::Failed(format!("{url} does not answer"))),
        }
    }

    /// The next event, or the reason why the connection closed.
    pub async fn next(&mut self) -> Result<RunUpdate, String> {
        loop {
            match timeout(SILENCE_TIMEOUT, self.0.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => {
                    // A newer server can send an event type that this CLI does not know.
                    if let Ok(event) = serde_json::from_str(&text) {
                        return Ok(event);
                    }
                }
                Ok(Some(Ok(Message::Close(Some(frame))))) if !frame.reason.is_empty() => {
                    return Err(frame.reason.to_string());
                }
                Ok(Some(Ok(Message::Close(_))) | None) => {
                    return Err("the server closed the connection".into());
                }
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(error))) => return Err(error.to_string()),
                Err(_) => return Err("the server does not answer".into()),
            }
        }
    }
}
