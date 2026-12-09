use crate::api::{Api, RunDetail, StepResult, TaskStatus};
use anyhow::Result;
use serde_json::Value;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};
use tokio::{sync::mpsc, task::JoinSet};

/// The time before a failed fetch can start again.
const RETRY: Duration = Duration::from_secs(2);

enum Entry {
    Loading,
    Ready(Option<Value>),
    Failed(Instant),
}

type Fetched = (String, Result<Option<StepResult>>);

/// The outputs of the completed steps of one run, keyed by node ID. A step result does not change
/// after the step finishes, so each step is fetched one time. Drop stops the open fetches.
pub struct Steps {
    api: Api,
    run_id: String,
    entries: HashMap<String, Entry>,
    sender: mpsc::UnboundedSender<Fetched>,
    receiver: mpsc::UnboundedReceiver<Fetched>,
    fetches: JoinSet<()>,
}

impl Steps {
    pub fn new(api: &Api, run_id: &str) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            api: api.clone(),
            run_id: run_id.to_owned(),
            entries: HashMap::new(),
            sender,
            receiver,
            fetches: JoinSet::new(),
        }
    }

    /// Starts a fetch of the step of `node_id`, unless the cache has it, a fetch is open, or the
    /// last fetch failed less than `RETRY` ago.
    pub fn fetch(&mut self, node_id: &str) {
        match self.entries.get(node_id) {
            Some(Entry::Loading | Entry::Ready(_)) => return,
            Some(Entry::Failed(at)) if at.elapsed() < RETRY => return,
            _ => {}
        }
        let Some(step) = node_id.rsplit(':').next() else {
            return;
        };
        self.entries.insert(node_id.to_owned(), Entry::Loading);
        let (api, run_id, step) = (self.api.clone(), self.run_id.clone(), step.to_owned());
        let (sender, node_id) = (self.sender.clone(), node_id.to_owned());
        self.fetches.spawn(async move {
            let fetched = api.step(&run_id, &step).await;
            let _ = sender.send((node_id, fetched));
        });
    }

    /// Takes the results of the fetches that ended.
    pub fn receive(&mut self) {
        while self.fetches.try_join_next().is_some() {}
        while let Ok((node_id, fetched)) = self.receiver.try_recv() {
            let entry = match fetched {
                Ok(Some(result)) => Entry::Ready(result.output),
                // `None`: the store has no result for the step yet.
                Ok(None) | Err(_) => Entry::Failed(Instant::now()),
            };
            self.entries.insert(node_id, entry);
        }
    }

    /// Puts the cached outputs into the completed tasks of `run`.
    pub fn fill(&self, run: &mut RunDetail) {
        for task in &mut run.tasks {
            if task.status == TaskStatus::Completed
                && task.output.is_none()
                && let Some(Entry::Ready(output)) = self.entries.get(&task.node_id)
            {
                task.output = Some(output.clone().unwrap_or(Value::Null));
            }
        }
    }
}

#[cfg(test)]
impl Steps {
    /// The node IDs that have a cache entry, sorted.
    pub fn requested(&self) -> Vec<String> {
        let mut ids: Vec<String> = self.entries.keys().cloned().collect();
        ids.sort();
        ids
    }
}
