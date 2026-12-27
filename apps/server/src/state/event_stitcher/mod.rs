use super::{
    ProjectState,
    history::{HistoryEvent, HistoryUpdate, ProjectHistory},
    queued_runs::{QueueUpdate, QueuedRun},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tresle_worker::RunId;

// `History` must come first: the fields of `QueuedRun` also match a `workflow_started` event.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum RunEvent {
    History(HistoryEvent),
    /// Always the first event of its run.
    Queued(QueuedRun),
}

/// What the subscribers of a project get. The JSON is one message of `/ws`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunUpdate {
    pub run_id: RunId,
    #[serde(flatten)]
    pub event: RunEvent,
}

/// Combines the history and the queue of one project. The only writer of its `ProjectState`.
pub(crate) struct EventStitcher {
    state: Arc<ProjectState>,
    history: mpsc::Receiver<HistoryUpdate>,
    queue: mpsc::Receiver<QueueUpdate>,
    history_caught_up: bool,
    queue_caught_up: bool,
}

impl EventStitcher {
    pub(crate) fn new(
        state: Arc<ProjectState>,
        history: mpsc::Receiver<HistoryUpdate>,
        queue: mpsc::Receiver<QueueUpdate>,
    ) -> Self {
        Self {
            state,
            history,
            queue,
            history_caught_up: false,
            queue_caught_up: false,
        }
    }

    /// Runs until `stop` is cancelled or a subscription ends.
    pub(crate) async fn run(mut self, stop: CancellationToken) {
        loop {
            tokio::select! {
                _ = stop.cancelled() => return,
                Some(update) = self.history.recv() => self.apply_history(update).await,
                Some(update) = self.queue.recv() => self.apply_queue(update).await,
                else => return,
            }
            self.state.loaded.send_replace(self.all_caught_up());
        }
    }

    async fn apply_history(&mut self, update: HistoryUpdate) {
        let mut history = self.state.history.write().await;
        match update {
            HistoryUpdate::Event { run_id, event } => {
                self.record(&mut history, run_id, RunEvent::History(*event));
            }
            HistoryUpdate::CaughtUp => self.history_caught_up = true,
            HistoryUpdate::Expired { first_sequence } => history.remove_before(first_sequence),
            HistoryUpdate::Reset => {
                self.history_caught_up = false;
                history.remove_before(u64::MAX);
            }
        }
    }

    async fn apply_queue(&mut self, update: QueueUpdate) {
        let mut history = self.state.history.write().await;
        match update {
            QueueUpdate::Queued { run_id, run } => {
                // A task message stays in the queue while a worker runs the task.
                if history.run(&run_id).is_none() {
                    self.record(&mut history, run_id, RunEvent::Queued(run));
                }
            }
            QueueUpdate::CaughtUp => self.queue_caught_up = true,
        }
    }

    /// Stores the event, and broadcasts it if it is live.
    fn record(&self, history: &mut ProjectHistory, run_id: RunId, event: RunEvent) {
        let live = match &event {
            RunEvent::History(_) => self.history_caught_up,
            // Without the full history, the run can be one that a worker already started.
            RunEvent::Queued(_) => self.all_caught_up(),
        };
        if live {
            // `Err` only means that there are no subscribers now.
            let _ = self.state.updates.send(RunUpdate {
                run_id: run_id.clone(),
                event: event.clone(),
            });
        }
        history.insert(run_id, event);
    }

    fn all_caught_up(&self) -> bool {
        self.history_caught_up && self.queue_caught_up
    }
}
