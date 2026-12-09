mod common;

use common::{WorkflowRegistration, World, connection, serial};
use futures_util::{StreamExt, future::join_all};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tresle_worker::{
    Client, DynamicTask, ExecutionId, Registration, RetryPolicy, RunId, RunningWorker, TaskContext,
    TaskError, Workflow, protocol,
};

const RUNS: usize = 150;
const DUPLICATE_EVERY: usize = 5;
const CLIENTS: usize = 3;
const ACK_WAIT_MS: u64 = 3000;
const CONCURRENCY: usize = 4;
const SETTLE_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Clone, Copy)]
enum Composition {
    Tasks,
    NestedWorkflows,
}

/// Deterministic 0..99 from a string, so a failed run can be replayed.
fn roll(value: &str) -> u32 {
    let hash = value.bytes().fold(2166136261u32, |hash, byte| {
        (hash ^ byte as u32).wrapping_mul(16777619)
    });
    hash % 100
}

fn poisoned(run_id: &str) -> bool {
    roll(&format!("{run_id}poison")) < 10
}

#[derive(Default)]
struct Stats {
    /// `<run_id>:<task_id>` to the number of starts.
    executions: HashMap<String, u32>,
    /// `<run_id>:<task_id>` to the workers that started it.
    started_by: HashMap<String, HashSet<String>>,
    /// `<worker>:<task_id>` to the number running now, and the highest such number.
    in_flight: HashMap<String, u32>,
    max_in_flight: HashMap<String, u32>,
}

type SharedStats = Arc<Mutex<Stats>>;

/// Records one task start, and lowers the in-flight count on drop.
struct Track {
    stats: SharedStats,
    key: String,
}

impl Track {
    fn start(stats: &SharedStats, worker: &str, context: &TaskContext) -> Self {
        let key = format!("{worker}:{}", context.task_id);
        let run = format!("{}:{}", context.run_id, context.task_id);
        let mut s = stats.lock().unwrap();
        let now = *s
            .in_flight
            .entry(key.clone())
            .and_modify(|n| *n += 1)
            .or_insert(1);
        let max = s.max_in_flight.entry(key.clone()).or_default();
        *max = (*max).max(now);
        *s.executions.entry(run.clone()).or_default() += 1;
        s.started_by.entry(run).or_default().insert(worker.into());
        Self {
            stats: stats.clone(),
            key,
        }
    }
}

impl Drop for Track {
    fn drop(&mut self) {
        *self
            .stats
            .lock()
            .unwrap()
            .in_flight
            .get_mut(&self.key)
            .unwrap() -= 1;
    }
}

#[derive(Clone)]
struct Tasks {
    add: DynamicTask<Value, Value>,
    double: DynamicTask<Value, Value>,
    finish: DynamicTask<Value, Value>,
    wf: Workflow<Value, Value>,
}

impl Tasks {
    /// Each worker gets its own task objects with the same ids, so the test sees which worker ran
    /// what.
    fn new(w: &World, worker: &str, stats: &SharedStats, composition: Composition) -> Self {
        let retry = RetryPolicy {
            max_attempts: 6,
            initial_delay_ms: 20,
            max_delay_ms: 200,
            ..Default::default()
        };
        // Each task sleeps up to `max_pause_ms` before `run`.
        let step = |name: &str,
                    max_pause_ms: u64,
                    run: fn(&Value, &TaskContext) -> Result<Value, TaskError>| {
            let (stats, worker, name_for_roll) =
                (stats.clone(), worker.to_string(), name.to_string());
            w.task(name, move |input: Value, context: TaskContext| {
                let track = Track::start(&stats, &worker, &context);
                let pause = roll(&format!("{}{name_for_roll}", context.run_id));
                async move {
                    let _track = track;
                    tokio::time::sleep(Duration::from_millis(pause as u64 % max_pause_ms)).await;
                    run(&input, &context)
                }
            })
            .retry(retry.clone())
        };
        let add = step("add", 60, |input, context| {
            if context.attempt == 1 && roll(&format!("{}flaky-add", context.run_id)) < 30 {
                return Err(TaskError::retryable("flaky add"));
            }
            Ok(json!({ "sum": input["a"].as_i64().unwrap() + input["b"].as_i64().unwrap() }))
        });
        let double = step("double", 80, |input, context| {
            if poisoned(context.run_id.as_str()) {
                return Err(TaskError::non_retryable("poison"));
            }
            if context.attempt <= 2 && roll(&format!("{}flaky-double", context.run_id)) < 20 {
                return Err(TaskError::retryable("flaky double"));
            }
            Ok(json!({ "doubled": input["sum"].as_i64().unwrap() * 2 }))
        });
        let finish = step("finish", 40, |input, _| {
            Ok(json!({ "result": input["doubled"].as_i64().unwrap() + 1 }))
        });
        let wf = match composition {
            Composition::Tasks => w.workflow("wf", &add).then(&double).then(&finish),
            Composition::NestedWorkflows => {
                let add_wf = w.workflow("nested-add", &add);
                let math = w.workflow("nested-math", add_wf).then(&double);
                let wrapped = w.workflow("nested-wrapped-math", math);
                let finish_wf = w.workflow("nested-finish", &finish);
                let pipeline = w.workflow("nested-pipeline", wrapped).then(finish_wf);
                w.workflow("wf", pipeline)
            }
        };
        Self {
            add,
            double,
            finish,
            wf,
        }
    }

    fn all(&self) -> Vec<Registration> {
        let mut registrations = vec![self.wf.clone().registration()];
        registrations.extend(self.pick(true, true, true));
        registrations
    }

    fn pick(&self, add: bool, double: bool, finish: bool) -> Vec<Registration> {
        [
            (add, &self.add),
            (double, &self.double),
            (finish, &self.finish),
        ]
        .into_iter()
        .filter(|(keep, _)| *keep)
        .map(|(_, task)| task.clone().registration(CONCURRENCY))
        .collect()
    }
}

struct Stress {
    w: World,
    stats: SharedStats,
    composition: Composition,
}

impl Stress {
    async fn worker(
        &self,
        name: &str,
        registrations: impl FnOnce(&Tasks) -> Vec<Registration>,
    ) -> RunningWorker {
        let tasks = Tasks::new(&self.w, name, &self.stats, self.composition);
        self.w
            .worker_with(
                |config| config.ack_wait_ms = ACK_WAIT_MS,
                registrations(&tasks),
            )
            .await
    }

    /// `None` while the run has no terminal record. Otherwise the step and the record.
    async fn terminal(&self, run_id: &RunId) -> Option<(u32, Value)> {
        for step in 0..3 {
            let subject =
                protocol::result_subject(&self.w.project, run_id, &ExecutionId::for_step(step));
            let record = self
                .w
                .run(run_id.as_str())
                .read(protocol::RESULTS_STREAM, &subject)
                .await?;
            if record["status"] == "failed" || step == 2 {
                return Some((step, record));
            }
        }
        unreachable!()
    }

    async fn history_counts(&self, run_ids: &HashSet<String>) -> Vec<(String, usize)> {
        let stream = self
            .w
            .js
            .get_stream(protocol::HISTORY_STREAM)
            .await
            .unwrap();
        let mut subjects = stream.info_with_subjects("tresle.history.>").await.unwrap();
        let mut counts = Vec::new();
        while let Some(entry) = subjects.next().await {
            let (subject, count) = entry.unwrap();
            let parts: Vec<_> = subject.split('.').collect();
            if run_ids.contains(parts[2]) {
                counts.push((subject, count));
            }
        }
        counts
    }
}

async fn run_stress(composition: Composition) {
    let _serial = serial().await;
    let s = Stress {
        w: World::new().await,
        stats: SharedStats::default(),
        composition,
    };
    let all = |t: &Tasks| t.all();
    let w_all_1 = s.worker("w-all-1", all).await;
    s.worker("w-all-2", all).await;
    let w_front = s
        .worker("w-front", |t| {
            let mut regs = vec![t.wf.clone().registration()];
            regs.extend(t.pick(true, true, false));
            regs
        })
        .await;
    s.worker("w-back", |t| t.pick(false, false, true)).await;

    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        clients.push(
            Client::connect(s.w.project.clone(), connection())
                .await
                .unwrap(),
        );
    }
    let wf = Tasks::new(&s.w, "client", &s.stats, composition)
        .wf
        .idempotency(Duration::from_secs(600), |input: &Value| {
            input["key"].as_str().unwrap_or_default().to_owned()
        });
    let inputs: Vec<Value> = (0..RUNS)
        .map(|i| {
            let key = s.w.id(&format!("r{i}"));
            json!({ "a": i, "b": roll(&key), "key": key })
        })
        .collect();

    // Every DUPLICATE_EVERY-th run is also sent by a second client, with the same idempotency key.
    let triggers = inputs.iter().enumerate().flat_map(|(i, input)| {
        let mut senders = vec![&clients[i % CLIENTS]];
        if i % DUPLICATE_EVERY == 0 {
            senders.push(&clients[(i + 1) % CLIENTS]);
        }
        let wf = &wf;
        senders.into_iter().map(move |client| async move {
            let result = client.trigger(wf, input.clone()).await.unwrap();
            (i, result.run_id, result.enqueued)
        })
    });
    // Stop two workers while runs are in flight, then add two late workers.
    let chaos = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        w_all_1.stop().await.unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        w_front.stop().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        s.worker("w-late-1", all).await;
        s.worker("w-late-2", |t| t.pick(false, true, true)).await;
    };
    let (results, ()) = tokio::join!(join_all(triggers), chaos);

    let mut by_input: HashMap<usize, (HashSet<String>, u32)> = HashMap::new();
    for (i, run_id, was_enqueued) in results {
        let entry = by_input.entry(i).or_default();
        entry.0.insert(run_id);
        entry.1 += was_enqueued as u32;
    }
    let mut runs: Vec<(RunId, Value)> = Vec::with_capacity(RUNS);
    for (i, input) in inputs.iter().enumerate() {
        let (run_ids, enqueued) = &by_input[&i];
        assert_eq!(
            run_ids.len(),
            1,
            "input {i} got more than one run ID: {run_ids:?}"
        );
        assert_eq!(*enqueued, 1, "input {i} was enqueued more than once");
        let run_id = run_ids.iter().next().unwrap().parse().unwrap();
        runs.push((run_id, input.clone()));
    }

    let deadline = tokio::time::Instant::now() + SETTLE_TIMEOUT;
    let states = loop {
        let states = join_all(runs.iter().map(|(run_id, _)| s.terminal(run_id))).await;
        if states.iter().all(Option::is_some) || tokio::time::Instant::now() > deadline {
            break states;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let stuck: Vec<_> = runs
        .iter()
        .zip(&states)
        .filter(|(_, state)| state.is_none())
        .map(|((run_id, _), _)| run_id.to_string())
        .collect();
    assert!(
        stuck.is_empty(),
        "runs without a terminal record: {stuck:?}"
    );

    for ((run_id, input), state) in runs.iter().zip(states) {
        let (step, record) = state.unwrap();
        if poisoned(run_id.as_str()) {
            assert_eq!(
                (
                    step,
                    record["status"].as_str(),
                    record["error"]["name"].as_str()
                ),
                (1, Some("failed"), Some("NonRetryableError")),
                "{run_id}"
            );
        } else {
            let expected = (input["a"].as_i64().unwrap() + input["b"].as_i64().unwrap()) * 2 + 1;
            assert_eq!(record["status"], "completed", "{run_id}: {record}");
            assert_eq!(record["output"], json!({ "result": expected }), "{run_id}");
        }
    }

    let run_ids: HashSet<String> = runs.iter().map(|(id, _)| id.to_string()).collect();
    let duplicates: Vec<_> = s
        .history_counts(&run_ids)
        .await
        .into_iter()
        .filter(|(_, count)| *count != 1)
        .collect();
    assert!(
        duplicates.is_empty(),
        "history subjects with more than one record: {duplicates:?}"
    );

    let (taken_over, extra) = {
        let stats = s.stats.lock().unwrap();
        let add_id = s.w.id("add");
        for run_id in &run_ids {
            assert!(
                stats.executions.contains_key(&format!("{run_id}:{add_id}")),
                "{run_id} never ran add"
            );
        }
        let over: Vec<_> = stats
            .max_in_flight
            .iter()
            .filter(|(_, n)| **n as usize > CONCURRENCY)
            .collect();
        assert!(over.is_empty(), "over the concurrency limit: {over:?}");
        let stopped = ["w-all-1", "w-front"];
        let taken_over = stats
            .started_by
            .values()
            .filter(|names| {
                names.iter().any(|n| stopped.contains(&n.as_str()))
                    && names.iter().any(|n| !stopped.contains(&n.as_str()))
            })
            .count();
        let extra = stats.executions.values().filter(|n| **n > 1).count();
        (taken_over, extra)
    };
    assert!(
        taken_over > 0,
        "no task moved from a stopped worker to another worker"
    );

    for name in ["add", "double", "finish"] {
        let id = s.w.id(name).parse().unwrap();
        let consumer = protocol::task_consumer(&s.w.project, &id, 1);
        assert_eq!(
            s.w.pending(protocol::TASKS_STREAM, &consumer).await,
            0,
            "{consumer}"
        );
        let reaper = protocol::reaper_consumer(&s.w.project, &id, 1);
        assert_eq!(
            s.w.pending(protocol::ADVISORIES_STREAM, &reaper).await,
            0,
            "{reaper}"
        );
    }
    println!(
        "stress: {RUNS} runs, {taken_over} tasks taken over after a stop, {extra} tasks run more than once"
    );
    s.w.stop_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "slow; run with `cargo test --test stress -- --ignored`"]
async fn task_chain_stress_each_run_ends_once_with_the_correct_result() {
    run_stress(Composition::Tasks).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "slow; run with `cargo test --test stress -- --ignored`"]
async fn nested_workflow_stress_each_run_ends_once_with_the_correct_result() {
    run_stress(Composition::NestedWorkflows).await;
}
