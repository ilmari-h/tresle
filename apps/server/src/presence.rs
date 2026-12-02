use crate::{Project, ServerError};
use futures_util::TryStreamExt;
use tresle_results_store::ProjectId;
use tresle_worker::protocol::{WORKERS_BUCKET, WorkerPresence};

/// The presence records of the live workers of `project`. An empty list if the bucket is missing.
pub(crate) async fn read_presences(
    id: &ProjectId,
    project: &Project,
) -> Result<Vec<WorkerPresence>, ServerError> {
    let Ok(bucket) = project.context.get_key_value(WORKERS_BUCKET).await else {
        return Ok(Vec::new());
    };
    let prefix = format!("{id}.");
    let keys: Vec<String> = bucket
        .keys()
        .await
        .map_err(ServerError::nats)?
        .try_filter(|key| std::future::ready(key.starts_with(&prefix)))
        .try_collect()
        .await
        .map_err(ServerError::nats)?;
    let mut presences = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(value) = bucket.get(&key).await.map_err(ServerError::nats)? else {
            continue;
        };
        match serde_json::from_slice::<WorkerPresence>(&value) {
            Ok(presence) => presences.push(presence),
            Err(error) => tracing::warn!("invalid presence record {key}: {error}"),
        }
    }
    Ok(presences)
}
