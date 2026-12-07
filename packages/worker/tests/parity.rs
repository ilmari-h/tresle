//! Runs the shared scenarios in `tests/fixtures/parity` with the Rust worker and client, and
//! compares the NATS traffic to the stored traces. `tests/parity.test.ts` compares the TypeScript
//! worker and client to the same traces. Set `TRESLE_UPDATE_TRACES=1` to write the traces.

mod common;

use common::{WorkflowRegistration, World, eventually};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tresle_worker::{DynamicTask, RetryPolicy, TaskContext, TaskError, Workflow, protocol};

#[derive(Deserialize)]
struct Scenario {
    name: String,
    tasks: Vec<TaskSpec>,
    #[serde(default)]
    workflows: Vec<WorkflowSpec>,
    target: String,
    input: Value,
    #[serde(default)]
    duplicate: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TaskSpec {
    name: String,
    behavior: Behavior,
    #[serde(default)]
    times: u32,
    retry: Option<RetryPolicy>,
    timeout_ms: Option<u64>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Behavior {
    AddOne,
    Double,
    FailTimes,
    FailNonRetryable,
    SleepPastTimeout,
}

#[derive(Deserialize)]
struct WorkflowSpec {
    name: String,
    steps: Vec<String>,
}

enum Part {
    Task(DynamicTask<Value, Value>),
    Workflow(Workflow<Value, Value>),
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/parity")
}

fn task(w: &World, spec: &TaskSpec) -> DynamicTask<Value, Value> {
    let (behavior, times) = (spec.behavior, spec.times);
    let mut task = w.task(
        &spec.name,
        move |input: Value, context: TaskContext| async move {
            let n = input.as_i64().unwrap();
            match behavior {
                Behavior::AddOne => Ok(json!(n + 1)),
                Behavior::Double => Ok(json!(n * 2)),
                Behavior::FailTimes if context.attempt <= times => {
                    Err(TaskError::retryable("boom"))
                }
                Behavior::FailTimes => Ok(input),
                Behavior::FailNonRetryable => Err(TaskError::non_retryable("nope")),
                Behavior::SleepPastTimeout => {
                    context.cancellation.cancelled().await;
                    Ok(input)
                }
            }
        },
    );
    if let Some(retry) = &spec.retry {
        task = task.retry(retry.clone());
    }
    if let Some(timeout_ms) = spec.timeout_ms {
        task = task.timeout_ms(timeout_ms);
    }
    task
}

fn compose(
    w: &World,
    spec: &WorkflowSpec,
    parts: &HashMap<String, Part>,
) -> Workflow<Value, Value> {
    let mut steps = spec.steps.iter().map(|name| &parts[name]);
    let mut workflow = match steps.next().unwrap() {
        Part::Task(task) => w.workflow(&spec.name, task),
        Part::Workflow(inner) => w.workflow(&spec.name, inner),
    };
    for part in steps {
        workflow = match part {
            Part::Task(task) => workflow.then(task),
            Part::Workflow(inner) => workflow.then(inner),
        };
    }
    workflow
}

/// Records every message on the server whose subject names this world, in server order.
struct Tap {
    entries: Arc<Mutex<Vec<Value>>>,
}

impl Tap {
    /// Replaces each of `versions` with `$WORKFLOW_VERSION`. The versions hash the IDs, and the
    /// IDs contain the suffix.
    async fn start(w: &World, versions: Vec<String>) -> Self {
        let mut subscriber = w.nats.subscribe(">").await.unwrap();
        w.nats.flush().await.unwrap();
        let entries = Arc::new(Mutex::new(Vec::new()));
        let suffix = w.id("");
        let sink = entries.clone();
        tokio::spawn(async move {
            while let Some(message) = subscriber.next().await {
                if let Some(entry) = normalize(&message, &suffix, &versions) {
                    sink.lock().unwrap().push(entry);
                }
            }
        });
        Self { entries }
    }

    fn len(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    /// Waits until no message arrives for `quiet`, then returns the trace sorted by subject.
    /// Entries with the same subject keep their order. The order across subjects depends on
    /// timing.
    async fn settle(self, quiet: Duration) -> Vec<Value> {
        loop {
            let before = self.len();
            tokio::time::sleep(quiet).await;
            if self.len() == before {
                let mut entries = self.entries.lock().unwrap().clone();
                entries.sort_by_key(|entry| match entry["subject"].as_str() {
                    Some(subject) => subject.to_string(),
                    None => format!("ack {}", entry["ack"].as_str().unwrap()),
                });
                return entries;
            }
        }
    }
}

/// Turns one message into a stable trace entry. Returns `None` for unrelated traffic and
/// heartbeats.
fn normalize(message: &async_nats::Message, suffix: &str, versions: &[String]) -> Option<Value> {
    let subject = message.subject.as_str();
    let delivery = message
        .reply
        .as_ref()
        .is_some_and(|reply| reply.starts_with("$JS.ACK."));
    let checkin = subject.starts_with("tresle.control.") || subject.contains(".tresle-checkin-");
    if !subject.contains(suffix) || delivery || checkin {
        return None;
    }
    let body = String::from_utf8_lossy(&message.payload).to_string();
    let entry =
        if let Some(rest) = subject.strip_prefix(&format!("$JS.ACK.{}.", protocol::TASKS_STREAM)) {
            if body.starts_with("+WPI") {
                return None;
            }
            // <consumer>.<delivered>.<stream seq>.<consumer seq>.<timestamp>.<pending>
            let parts: Vec<_> = rest.split('.').collect();
            json!({ "ack": parts[0], "delivery": parts[1].parse::<u64>().unwrap(), "body": body })
        } else if subject.starts_with("tresle.") {
            let headers: BTreeMap<String, String> = message
                .headers
                .iter()
                .flat_map(|headers| headers.iter())
                .map(|(name, values)| {
                    let values: Vec<_> = values.iter().map(|value| value.as_str()).collect();
                    (name.to_string(), values.join(","))
                })
                .collect();
            let mut body = if body.is_empty() {
                Value::Null
            } else {
                serde_json::from_str(&body).unwrap_or(Value::String(body))
            };
            mask_times(&mut body);
            json!({ "subject": subject, "headers": headers, "body": body })
        } else {
            return None;
        };
    let mut text = entry.to_string();
    for version in versions {
        text = text.replace(version.as_str(), "$WORKFLOW_VERSION");
    }
    Some(serde_json::from_str(&text.replace(suffix, "")).unwrap())
}

fn mask_times(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                if key == "at" {
                    *value = json!("$AT");
                } else {
                    mask_times(value);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(mask_times),
        _ => {}
    }
}

async fn trace(scenario: &Scenario) -> Vec<Value> {
    let w = World::new().await;
    let mut parts = HashMap::new();
    for spec in &scenario.tasks {
        parts.insert(spec.name.clone(), Part::Task(task(&w, spec)));
    }
    for spec in &scenario.workflows {
        let workflow = compose(&w, spec, &parts);
        parts.insert(spec.name.clone(), Part::Workflow(workflow));
    }

    let versions = parts
        .values()
        .filter_map(|part| match part {
            Part::Workflow(workflow) => Some(workflow.version().to_string()),
            Part::Task(_) => None,
        })
        .collect();
    let tap = Tap::start(&w, versions).await;

    // The worker registers the workflow before the client can trigger it.
    let mut registrations = Vec::new();
    for part in parts.values() {
        match part {
            Part::Task(task) => registrations.push(task.clone().registration(1)),
            Part::Workflow(workflow) if workflow.id().as_str() == w.id(&scenario.target) => {
                registrations.push(workflow.clone().registration());
            }
            Part::Workflow(_) => {}
        }
    }
    w.worker(registrations).await;

    let triggers = if scenario.duplicate { 2 } else { 1 };
    let key = |_: &Value| "duplicate".to_owned();
    let mut run_id = String::new();
    let last_step = match &parts[&scenario.target] {
        Part::Task(task) => {
            let task = if scenario.duplicate {
                task.clone().idempotency(Duration::from_secs(60), key)
            } else {
                task.clone()
            };
            for _ in 0..triggers {
                run_id = w
                    .trigger(&task, scenario.input.clone())
                    .await
                    .id
                    .to_string();
            }
            0
        }
        Part::Workflow(workflow) => {
            let workflow = if scenario.duplicate {
                workflow.clone().idempotency(Duration::from_secs(60), key)
            } else {
                workflow.clone()
            };
            for _ in 0..triggers {
                run_id = w
                    .trigger(&workflow, scenario.input.clone())
                    .await
                    .id
                    .to_string();
            }
            workflow_steps(&workflow) - 1
        }
    };
    let run = w.run(&run_id);

    eventually("a terminal result", || async {
        for step in 0..=last_step {
            let subject =
                protocol::result_subject(&run.project, &run.id, &step.to_string().parse().unwrap());
            let result = run.read(protocol::RESULTS_STREAM, &subject).await?;
            if result["status"] == "failed" || step == last_step {
                return Some(());
            }
        }
        None
    })
    .await;
    let entries = tap.settle(Duration::from_millis(500)).await;
    without_run_id(entries, &run_id)
}

/// Replaces the random run ID with `$RUN_ID`. The body of an idempotency message is a run ID,
/// also the run ID of a rejected claim.
fn without_run_id(entries: Vec<Value>, run_id: &str) -> Vec<Value> {
    entries
        .into_iter()
        .map(|mut entry| {
            if entry["subject"]
                .as_str()
                .is_some_and(|subject| subject.starts_with("tresle.idempotency."))
            {
                entry["body"] = json!("$RUN_ID");
            }
            serde_json::from_str(&entry.to_string().replace(run_id, "$RUN_ID")).unwrap()
        })
        .collect()
}

fn workflow_steps(workflow: &Workflow<Value, Value>) -> u32 {
    use tresle_worker::Composable;
    workflow.workflow_steps().len() as u32
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_rust_worker_and_client_match_the_shared_traces() {
    let scenarios: Vec<Scenario> =
        serde_json::from_slice(&std::fs::read(fixtures().join("scenarios.json")).unwrap()).unwrap();
    let update = std::env::var_os("TRESLE_UPDATE_TRACES").is_some();
    for scenario in &scenarios {
        let actual = trace(scenario).await;
        let path = fixtures().join(format!("{}.trace.json", scenario.name));
        if update {
            std::fs::write(&path, serde_json::to_string_pretty(&actual).unwrap() + "\n").unwrap();
            continue;
        }
        let expected: Vec<Value> = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            serde_json::to_string_pretty(&actual).unwrap(),
            serde_json::to_string_pretty(&expected).unwrap(),
            "scenario {}",
            scenario.name
        );
    }
}
