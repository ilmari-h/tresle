use crate::error::TaskError;
use std::{future::Future, pin::Pin, sync::Arc};
use tresle_tasks::TaskContext;

pub(crate) type HandlerFuture =
    Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send>>;
pub(crate) type Handler =
    Arc<dyn Fn(serde_json::Value, TaskContext) -> HandlerFuture + Send + Sync>;
