use super::{Connection, Live};
use anyhow::Result;
use std::{future::Future, time::Duration};
use tokio::sync::{
    broadcast::error::{RecvError, TryRecvError},
    watch,
};
use tokio_util::task::AbortOnDropHandle;
use tresle_server::RunUpdate;

/// The time after a failed load.
const RETRY: Duration = Duration::from_secs(1);

/// Data that the API gives one time, and that the events then change.
pub trait View: Send + Sync + 'static {
    type Data: Clone + Send + Sync + 'static;

    fn load(&self) -> impl Future<Output = Result<Self::Data>> + Send;

    /// `events` can include events that `data` already has.
    fn apply(
        &self,
        data: &mut Self::Data,
        events: &[RunUpdate],
    ) -> impl Future<Output = Result<()>> + Send;
}

pub enum Loaded<T> {
    Waiting,
    Data(T),
    /// The error, and the last data.
    Failed(String, Option<T>),
}

impl<T> Loaded<T> {
    /// The newest data, also after a failure.
    pub fn data(&self) -> Option<&T> {
        match self {
            Self::Data(data) | Self::Failed(_, Some(data)) => Some(data),
            Self::Failed(_, None) | Self::Waiting => None,
        }
    }
}

/// Keeps the data of a [`View`] up to date in a background task. Drop stops the task.
pub struct Follow<T> {
    receiver: watch::Receiver<Loaded<T>>,
    _task: AbortOnDropHandle<()>,
}

impl<T: Clone + Send + Sync + 'static> Follow<T> {
    pub fn start(live: &Live, view: impl View<Data = T>) -> Self {
        let (sender, receiver) = watch::channel(Loaded::Waiting);
        let task = tokio::spawn(run(live.clone(), view, sender));
        Self {
            receiver,
            _task: AbortOnDropHandle::new(task),
        }
    }

    /// Hold the guard only for a short time: the background task waits for it.
    pub fn latest(&self) -> watch::Ref<'_, Loaded<T>> {
        self.receiver.borrow()
    }

    /// Waits for a change after the last call. An error if no more changes come.
    pub async fn changed(&mut self) -> Result<()> {
        Ok(self.receiver.changed().await?)
    }
}

async fn run<V: View>(live: Live, view: V, sender: watch::Sender<Loaded<V::Data>>) {
    let fail = |reason: String| {
        sender.send_modify(|loaded| {
            let last = loaded.data().cloned();
            *loaded = Loaded::Failed(reason, last);
        });
    };
    let mut connection = live.connection();
    loop {
        let now = connection.borrow_and_update().clone();
        match now {
            Connection::Open => {
                if let Err(error) = keep(&live, &view, &mut connection, &sender).await {
                    fail(format!("{error:#}"));
                    tokio::time::sleep(RETRY).await;
                }
                continue;
            }
            Connection::Lost(reason) | Connection::Refused(reason) => fail(reason),
            Connection::Connecting => {}
        }
        if connection.changed().await.is_err() {
            return;
        }
    }
}

/// Loads the data, then applies each event. Returns when a new load is necessary.
async fn keep<V: View>(
    live: &Live,
    view: &V,
    connection: &mut watch::Receiver<Connection>,
    sender: &watch::Sender<Loaded<V::Data>>,
) -> Result<()> {
    // Before the load, so that no event falls between them.
    let mut events = live.events();
    let mut data = view.load().await?;
    loop {
        sender.send_replace(Loaded::Data(data.clone()));
        let first = tokio::select! {
            _ = connection.changed() => return Ok(()),
            event = events.recv() => match event {
                Ok(event) => event,
                Err(RecvError::Lagged(_) | RecvError::Closed) => return Ok(()),
            },
        };
        let mut batch = vec![first];
        loop {
            match events.try_recv() {
                Ok(event) => batch.push(event),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Lagged(_) | TryRecvError::Closed) => return Ok(()),
            }
        }
        view.apply(&mut data, &batch).await?;
    }
}
