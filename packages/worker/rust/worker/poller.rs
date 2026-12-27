use super::Engine;
use crate::error::WorkerError;
use async_nats::jetstream::{self, consumer::PullConsumer};
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};
use tracing::{error, warn};

const PULL_EXPIRES: Duration = Duration::from_secs(2);

/// Pulls one message at a time from `consumer` and runs `handle` on it, until the engine stops.
/// Waits for `pull_backoff` after a failed pull.
pub(super) async fn run_poller<F, Fut>(engine: Arc<Engine>, consumer: PullConsumer, handle: F)
where
    F: Fn(Arc<Engine>, jetstream::Message) -> Fut + Send + Sync + 'static,
    Fut: FutureResult,
{
    let mut failures = 0u32;
    while !engine.stop.is_cancelled() {
        let result = async {
            let mut messages = consumer
                .fetch()
                .max_messages(1)
                .expires(PULL_EXPIRES)
                .messages()
                .await
                .map_err(WorkerError::nats)?;
            match messages.next().await {
                Some(Ok(message)) => Ok(Some(message)),
                Some(Err(error)) => Err(WorkerError::nats(error)),
                None => Ok(None),
            }
        }
        .await;
        let message = match result {
            Ok(message) => {
                failures = 0;
                message
            }
            Err(error) => {
                if engine.stop.is_cancelled() {
                    return;
                }
                failures += 1;
                let delay = engine.config.pull_backoff.delay(failures);
                warn!(
                    "pull from {} failed ({failures} in a row), retrying in {}ms: {error}",
                    consumer.cached_info().name,
                    delay.as_millis()
                );
                tokio::select! { _ = engine.stop.cancelled() => return, _ = tokio::time::sleep(delay) => {} }
                continue;
            }
        };
        let Some(message) = message else {
            continue;
        };
        let subject = message.subject.to_string();
        let sequence = message
            .info()
            .map(|info| info.stream_sequence)
            .unwrap_or_default();
        if let Err(error) = handle(engine.clone(), message).await_result().await {
            error!("handler for {subject} seq {sequence} threw: {error}");
        }
    }
}

pub(super) trait FutureResult:
    std::future::Future<Output = Result<(), WorkerError>> + Send + 'static
{
    fn await_result(self) -> Self
    where
        Self: Sized,
    {
        self
    }
}
impl<T> FutureResult for T where
    T: std::future::Future<Output = Result<(), WorkerError>> + Send + 'static
{
}
