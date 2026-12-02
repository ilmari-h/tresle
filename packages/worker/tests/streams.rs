mod common;

use async_nats::jetstream::{self, stream};
use async_trait::async_trait;
use common::{World, config, connection, serial};
use serde_json::Value;
use std::{future::Future, sync::Arc, time::Duration};
use tresle_worker::{
    Client, Project, ResultKey, ResultsStore, ResultsStoreError, StreamMode, TaskResult, Worker,
    protocol,
};

struct PassthroughResultsStore;

#[async_trait]
impl ResultsStore for PassthroughResultsStore {
    async fn get(&self, _key: &ResultKey) -> Result<Option<TaskResult>, ResultsStoreError> {
        Ok(None)
    }

    async fn put_if_absent(
        &self,
        _key: &ResultKey,
        result: TaskResult,
    ) -> Result<TaskResult, ResultsStoreError> {
        Ok(result)
    }
}

/// Runs `body` with a changed history stream, and restores the stream also when `body` panics.
async fn with_history_config<Fut>(
    js: &jetstream::Context,
    change: impl FnOnce(&mut stream::Config),
    body: Fut,
) where
    Fut: Future<Output = ()> + Send + 'static,
{
    let original = js
        .get_stream(protocol::HISTORY_STREAM)
        .await
        .unwrap()
        .cached_info()
        .config
        .clone();
    let mut changed = original.clone();
    change(&mut changed);
    js.update_stream(&changed).await.unwrap();
    let result = tokio::spawn(body).await;
    js.update_stream(&original).await.unwrap();
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}

async fn connect(mode: StreamMode) -> Result<Client, String> {
    let config = tresle_worker::ConnectionConfig {
        stream_mode: Some(mode),
        ..connection()
    };
    Client::connect("streams".parse().unwrap(), config)
        .await
        .map_err(|error| error.to_string())
}

#[tokio::test]
async fn the_client_and_the_worker_do_not_change_a_stream_that_exists() {
    let _serial = serial().await;
    let w = World::new().await;
    let three_days = Duration::from_secs(3 * 24 * 60 * 60);
    let subjects = vec!["tresle.history.>".to_string(), "ops.extra.>".to_string()];
    let js = w.js.clone();
    let expected = subjects.clone();
    let noop = w.task("noop", |_: Value, _| async { Ok(()) });

    with_history_config(
        &js.clone(),
        |config| {
            config.max_age = three_days;
            config.subjects = subjects;
        },
        async move {
            connect(StreamMode::Create)
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
            w.worker([noop.registration(1)]).await;

            let mut stream = js.get_stream(protocol::HISTORY_STREAM).await.unwrap();
            let config = &stream.info().await.unwrap().config;
            assert_eq!(config.max_age, three_days);
            assert_eq!(config.subjects, expected);
            w.stop_all().await;
        },
    )
    .await;
}

#[tokio::test]
async fn a_missing_stream_is_created_only_in_create_mode() {
    let _serial = serial().await;
    let w = World::new().await;
    w.js.delete_stream(protocol::ADVISORIES_STREAM)
        .await
        .unwrap();

    let error = connect(StreamMode::Require).await.err().unwrap();
    assert!(
        error.contains("stream TRESLE_ADVISORIES does not exist"),
        "{error}"
    );

    connect(StreamMode::Create).await.unwrap();
    let mut stream = w.js.get_stream(protocol::ADVISORIES_STREAM).await.unwrap();
    assert_eq!(
        stream.info().await.unwrap().config.subjects,
        [format!(
            "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{}.*",
            protocol::TASKS_STREAM
        )]
    );
}

#[tokio::test]
async fn a_custom_store_worker_does_not_require_the_results_stream() {
    let _serial = serial().await;
    let w = World::new().await;
    let original =
        w.js.get_stream(protocol::RESULTS_STREAM)
            .await
            .unwrap()
            .cached_info()
            .config
            .clone();
    w.js.delete_stream(protocol::RESULTS_STREAM).await.unwrap();
    let task = w.task("custom-store", |_: Value, _| async { Ok(()) });
    let required = tresle_worker::ConnectionConfig {
        stream_mode: Some(StreamMode::Require),
        ..connection()
    };

    let result = Worker::new(
        config(),
        vec![Project::new("streams", required, vec![task.registration(1)]).unwrap()],
    )
    .with_result_store(Arc::new(PassthroughResultsStore))
    .start()
    .await;
    if let Ok(running) = &result {
        running.stop().await.unwrap();
    }
    w.js.create_stream(original).await.unwrap();
    result.expect("start a custom-store worker without TRESLE_RESULTS");
}

#[tokio::test]
async fn a_stream_without_the_tresle_subjects_is_rejected() {
    let _serial = serial().await;
    let w = World::new().await;
    with_history_config(
        &w.js,
        |config| config.subjects = vec!["ops.other.>".into()],
        async {
            let error = connect(StreamMode::Create).await.err().unwrap();
            assert!(
                error.contains("stream TRESLE_HISTORY is not compatible"),
                "{error}"
            );
        },
    )
    .await;
}
