use super::Project;
use crate::ServerError;
use futures_util::TryStreamExt;
use tresle_worker::protocol::{WORKERS_BUCKET, WorkerPresence};

impl Project {
    /// The presence records of the live workers. An empty list if the bucket is missing.
    pub(super) async fn presences(&self) -> Result<Vec<WorkerPresence>, ServerError> {
        let Ok(bucket) = self.context.get_key_value(WORKERS_BUCKET).await else {
            return Ok(Vec::new());
        };
        let prefix = format!("{}.", self.id);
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
}
