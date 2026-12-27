<div align="center">
  <img src="./logo.svg" alt="Tresle logo" width="90" />
  <h1><code>tresle</code></h1>
</div>

Tresle (a deliberate misspelling of *trestle*) is a solution for durable workflows and background tasks that you can self-host.
It is built on top of NATS JetStream.

**Features:**
- Easy to self-host and run on your existing infra
  - Scale as far as needed by scaling your NATS deployment and by adding workers
  - API keys, environment variables and other secrets never have to leave your network
- Background tasks
  - Trigger tasks from application code to run in the background
    - You can use Rust or TypeScript bindings, or call NATS JetStream directly
  - Write task definitions in either TypeScript or Rust
  - Tresle handles delivery, orchestration and retry logic
- Durable workflows
  - Compose tasks into workflows to implement complex logic with deterministic order of execution
  - Predicatble, task-level retry logic that survives failures, crashes and re-deployments
- Task versioning
  - Easily and safely migrate your tasks on existing deployments
- Low latency
  - Task execution starts milliseconds from invocation
- Fine-grained control over your worker fleet
  - Configure dedicated workers for specific tasks
    - E.g. you can setup a dedicated worker for computationally heavy tasks on a more powerful machine

## Use

You can write task definitions in Rust or TypeScript.
Tasks can also be invoked in a language agnostic way, the only thing you need is a NATS connection.
A TypeScript client can trigger a Rust task, and vice versa.

### TypeScript

Use `@tresle/tasks` to define and trigger tasks and workflows. Use `@tresle/worker` to run a worker.

```ts
import { createClient, task, workflow } from "@tresle/tasks";
import { Worker } from "@tresle/worker";
import { z } from "zod";

const order = z.object({
  orderId: z.string(),
  customerEmail: z.string().email(),
  items: z.array(z.object({ sku: z.string(), quantity: z.number() })),
});
const reservedOrder = order.extend({ reservationId: z.string() });

export const fetchOrder = task({
  id: "fetch-order",
  version: 1,
  input: z.object({ orderId: z.string() }),
  run: ({ orderId }) => commerceApi.getOrder(orderId),
});

export const reserveInventory = task({
  id: "reserve-inventory",
  version: 1,
  input: order,
  run: async (input) => ({
    ...input,
    ...(await warehouseApi.reserve(input.orderId, input.items)),
  }),
});

export const sendConfirmation = task({
  id: "send-confirmation",
  version: 1,
  input: reservedOrder,
  run: (input) => emailApi.sendConfirmation(input.customerEmail, input.orderId),
});

// The snippet omits the mock API clients.
export const fulfillOrder = workflow({
  id: "fulfill-order",
  run: fetchOrder.then(reserveInventory).then(sendConfirmation),
});

// Worker process
await new Worker({}, [
  {
    project: "shop",
    connection: { servers: "nats://localhost:4222" },
    tasks: [
      { workflow: fulfillOrder },
      { task: fetchOrder },
      { task: reserveInventory },
      { task: sendConfirmation },
    ],
  },
]).start();

// Client process
const client = await createClient({ servers: "nats://localhost:4222", project: "shop" });
await client.trigger(fulfillOrder, { orderId: "order-1042" });
```

### Rust

Use `tresle-tasks` to define tasks and workflows. Use `tresle-worker` to run a worker and to trigger tasks and workflows.

A task is a type that implements `Task`. The type is the handle: a worker registers it, a workflow composes it, and a client triggers it. A bad `ID` or a `VERSION` of 0 stops the build.

```rust
// The tasks crate. It depends only on tresle-tasks.
use serde::{Deserialize, Serialize};
use tresle_tasks::{IdError, Task, TaskContext, TaskError, Workflow};

#[derive(Deserialize, Serialize)]
pub struct Order { pub order_id: String }

pub struct FetchOrder;

impl Task for FetchOrder {
    const ID: &'static str = "fetch-order";
    const VERSION: u32 = 1;
    type Input = Order;
    type Output = Order;
    type Deps = Db;

    async fn run(db: Db, input: Order, context: TaskContext) -> Result<Order, TaskError> {
        context.info(format!("fetching {}", input.order_id));
        db.order(&input.order_id).await
    }
}

pub fn fulfil_order() -> Result<Workflow<Order, Receipt>, IdError> {
    Ok(Workflow::new("fulfil-order", FetchOrder)?.then(Charge).then(SendEmail))
}
```

`Deps` is the process-local value that the worker gives to each run, for example a database pool. Use `()` for a task without dependencies. `RETRY`, `TIMEOUT_MS`, and `idempotency` have defaults. A task overrides only the ones it needs.

```rust
// The worker crate. It depends on tresle-worker and the tasks crate.
use tresle_worker::{Client, ConnectionConfig, Project, Worker, WorkerConfig};

let connection = ConnectionConfig::default();
let running = Worker::new(
    WorkerConfig::default(),
    vec![
        Project::new("shop", connection.clone())?
            .task(FetchOrder, db.clone(), 10)
            .task(Charge, payments.clone(), 4)
            .task(SendEmail, (), 4)
            .workflow(fulfil_order()?),
    ],
).start().await?;

// A client needs tresle-worker and the tasks crate.
let client = Client::connect("shop".parse()?, connection).await?;
client.trigger(&fulfil_order()?, Order { order_id: "order-1042".into() }).await?;
client.trigger(&SendEmail, receipt).await?;
```

See the complete runnable Rust example: [the tasks crate](./examples/rust/tasks/src/lib.rs) and [the worker](./examples/rust/worker/src/main.rs).

### NATS JetStream

Any JetStream client can invoke a registered task. Publish the input envelope to the task subject `tresle.task.<project>.<id>.<version>`. Make a new random run ID for each run, for example a 21-character nanoid, and use the message ID `<project>:<run ID>:0`.

```text
subject: tresle.task.shop.sum.1

headers:
  Nats-Msg-Id: shop:V1StGXR8_Z5jdHi6B-myT:0
  Tresle-Run-Id: V1StGXR8_Z5jdHi6B-myT

payload:
  {"input":{"a":1,"b":2}}
```

To start a registered workflow, publish to its first task subject. Put the workflow ID in the workflow-start header and the workflow version in the version header. The worker log shows the version of each workflow that it registers, for example `registered workflow shop/our-workflow@3f1c0a9e5b7d2c41`.

```text
subject: tresle.task.shop.sum.1

headers:
  Nats-Msg-Id: shop:V1StGXR8_Z5jdHi6B-myT:0
  Tresle-Run-Id: V1StGXR8_Z5jdHi6B-myT
  Tresle-Workflow-Start: our-workflow
  Tresle-Workflow-Version: 3f1c0a9e5b7d2c41

payload:
  {"input":{"a":1,"b":2}}
```

## Idempotency

A task or a workflow can have an idempotency key. During the TTL, a trigger with the same key returns the run ID of the first trigger, with `enqueued: false`, and starts no new run.

```ts
const charge = task({
  id: "charge-card",
  version: 1,
  input: z.object({ orderId: z.string(), cents: z.number() }),
  idempotency: { ttl: 24 * 60 * 60 * 1000, key: (input) => input.orderId },
  run: async (input) => payments.charge(input),
});
```

```rust
impl Task for ChargeCard {
    // ID, VERSION, the types, and run
    fn idempotency(input: &ChargeInput) -> Option<Idempotency> {
        Some(Idempotency { ttl: Duration::from_secs(24 * 60 * 60), key: input.order_id.clone() })
    }
}

let charge = Workflow::new("checkout", ChargeCard)?
    .then(SendReceipt)
    .idempotency(Duration::from_secs(60 * 60), |input: &ChargeInput| input.order_id.clone());
```

`key` can also be a plain string in TypeScript. The scope of a key is the project and the task or workflow ID.

A raw JetStream client claims a key before it publishes the trigger. Publish the run ID to `tresle.idempotency.<project>.<task or workflow ID>.<first 32 hex characters of the SHA-256 of the key>` with `Nats-Expected-Last-Subject-Sequence: 0` and `Nats-TTL: <seconds>`. If NATS rejects the publish, read the last message on that subject: its body is the run ID of the existing run. Then publish the trigger with that run ID.

## Task versions

Each task has a `version`: an integer from 1. Increase it when a change to the task is not compatible with runs that already exist.

- A worker gets only the messages for the task versions that it registers.
- A trigger uses the version of the task definition that it gets.
- A message for a version that no worker registers stays in `TRESLE_TASKS` until a worker with that version starts.

Before you stop the workers of an old version, make sure that its consumer `task_<id>_v<version>` has no pending messages.

## Workflow versions

A workflow has no version field. Its version is a hash of its steps: the order of the tasks, their versions, and the nested workflow paths. A change to any of these gives a new version.

- When a worker starts, it writes each workflow that it registers to `TRESLE_WORKFLOWS`. An entry never changes.
- A trigger sends the workflow version with the start message. The client gives an error if no worker registered that version.
- Each step message has the workflow version. The worker that gets it reads the definition from `TRESLE_WORKFLOWS`, not from its own registrations. So a worker without that workflow, or with an older definition, can run its steps.
- All steps of a run use the definition of the version that started it, also after a deploy.

Do not delete an entry from `TRESLE_WORKFLOWS` while a run uses it.

## Projects

Each project in a worker has its own NATS connection. To isolate projects, give each project the credentials of its own NATS account:

```ts
new Worker({}, [
  {
    project: "billing",
    connection: { servers, auth: { type: "credentials", path: "billing.creds" } },
    tasks,
  },
  {
    project: "support",
    connection: { servers, auth: { type: "credentials", path: "support.creds" } },
    tasks,
  },
]);
```

## Server

`apps/server` holds the list of projects and the result store of each project. It serves the API and answers the worker check-ins. Start it with a config file:

```toml
listen = "0.0.0.0:8765"
signing_key = "server.key"

[[projects]]
id = "billing"
# tokens_valid_after = "2026-12-06T12:00:00Z"

[projects.connection]
servers = ["nats://localhost:4222"]
auth = { type = "credentials", path = "billing.creds" }
```

```sh
cargo run -p tresle-server -- keygen --out server.key
cargo run -p tresle-server -- server.toml
```

The binary uses the NATS result store for each project. For a different store, use the `tresle-server` library with your own `main` and give each project its store with `Server::builder().project(id, connection, store)`.

When a worker starts, each of its projects checks in with the server over the NATS connection of that project. The worker stops if no server serves the project, or if the worker and the server do not read and write the same result store.

### Tokens

Each API call needs `Authorization: Bearer <token>`. A token is a JWT that the server signs with its Ed25519 key. The server stores no tokens.

- A project token reads and triggers the runs of one project. The routes take the project from the token.
- An admin token only mints project tokens.

```sh
tresle-server admin-token --config server.toml --ttl 30d   # prints an admin token
tresle --token <admin token> token create billing --ttl 90d  # prints a project token
```

To revoke all tokens of one project, set `tokens_valid_after` for that project. The server then rejects each token of that project that is older than that time. To revoke all tokens, make a new key.

`tresle-server openapi` prints the OpenAPI document of the `/api` routes. The docs site uses it as `openapi.json`.

| Route | Token | Response |
|---|---|---|
| `POST /api/runs` | project | Triggers a task or a workflow. Body: `{ "task": { "id", "version" } }` or `{ "workflow": { "id", "version" } }`, `"input"`, and an optional `"idempotency": { "key", "ttlMs" }`. Returns `{ "runId", "enqueued" }`. |
| `GET /api/runs?limit&cursor` | project | Runs, newest first. For a standalone task run, `workflowId` is the task ID. |
| `GET /api/runs/{runId}` | project | One run with its tasks, workflows, and durations |
| `GET /api/runs/{runId}/steps/{step}` | project | The stored result of one step |
| `GET /api/workers` | project | Live workers, with their tasks, workflow versions, host, and uptime |
| `GET /api/tasks` | project | One row for each task version: pending, in progress, and live workers |
| `GET /ws` | project | A WebSocket that sends each new run event of the project |
| `POST /api/tokens` | admin | Body `{ "project", "ttl" }`. Returns `{ "token", "expiresAt" }`. |

```ts
const client = await createClient({ api: { url: "https://tresle.example", token } });
```

```rust
let client = Client::connect_api("https://tresle.example", &token)?; // cargo feature "api"
```

## CLI

`apps/cli` builds the `tresle` command. It reads the API at `--server` or `TRESLE_SERVER` (default `http://localhost:8765`), with the token from `--token` or `TRESLE_TOKEN`.

```sh
cargo run -p tresle-cli -- workers
```

| Command | Shows |
|---|---|
| `tresle workers` | Live workers, with their tasks and workflows |
| `tresle tasks` | Each task version, with its queue and live workers |
| `tresle runs [--status S] [--limit N]` | Runs, newest first |
| `tresle run <run-id>` | One run, with its steps and its result |
| `tresle watch` | All runs, updated live. Needs a terminal. |
| `tresle watch <run-id>` | One run, updated until it ends. Exits with 1 if the run fails. |
| `tresle dev` | Starts NATS, the server, and a worker on this computer, then prints each run event |
| `tresle token create <project> [--ttl 90d]` | A new project token. Needs an admin token. |

`tresle watch` and `tresle dev` get their updates from `GET /ws`.

## JetStream layout

| Object | Use |
|---|---|
| Stream `TRESLE_TASKS` | Work queue for subjects `tresle.task.<project>.<id>.<version>`. |
| Stream `TRESLE_HISTORY` | Execution events and one terminal receipt for each task execution. |
| Stream `TRESLE_RESULTS` | Complete task inputs and outputs or failure reasons. |
| Stream `TRESLE_WORKFLOWS` | One immutable entry for each registered workflow version. |
| Stream `TRESLE_ADVISORIES` | Work queue. Stores the `MAX_DELIVERIES` advisories of `TRESLE_TASKS`. |
| Stream `TRESLE_IDEMPOTENCY` | One message for each live idempotency key. Its body is the run ID, and it expires after the TTL of the key. |
| Key-value bucket `TRESLE_WORKERS` | One presence entry for each live worker and project. A worker writes it every 10 seconds and deletes it when it stops. |
| Consumer `<project>_task_<id>_v<version>` | One durable pull consumer for each registered task version in a project. |
| Consumer `<project>_reap_<id>_v<version>` on `TRESLE_ADVISORIES` | One for each task consumer. Fails the messages of that task that use all their deliveries. |

The default result store uses `TRESLE_RESULTS`.

## Streams on your NATS

The NATS owner creates and tunes the streams. Tresle does not set replicas, limits, or max age.

- The client and the worker never change a stream that exists. They check that it has the tresle subjects and the correct retention, and stop with an error if not.
- If a stream is missing and `NODE_ENV` is `development` or `test`, they create it with 1 replica and the defaults in `DEFAULT_STREAMS`.
- If a stream is missing and `NODE_ENV` has any other value, or no value, they stop with an error.

Example for a cluster of 3 nodes:

```sh
nats stream add TRESLE_TASKS --subjects 'tresle.task.>' \
  --retention work --storage file --replicas 3 --dupe-window 24h --defaults
nats stream add TRESLE_HISTORY --subjects 'tresle.history.>' \
  --retention limits --storage file --replicas 3 --max-age 7d --dupe-window 24h --defaults
nats stream add TRESLE_RESULTS --subjects 'tresle.result.>' \
  --retention limits --storage file --replicas 3 --max-age 8d --dupe-window 24h --defaults
nats stream add TRESLE_WORKFLOWS --subjects 'tresle.workflow.>' \
  --retention limits --storage file --replicas 3 --defaults
nats stream add TRESLE_ADVISORIES --subjects '$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.TRESLE_TASKS.*' \
  --retention work --storage file --replicas 3 --max-age 7d --defaults
nats kv add TRESLE_WORKERS --history 1 --ttl 30s --storage file --replicas 3
nats stream add TRESLE_IDEMPOTENCY --subjects 'tresle.idempotency.>' \
  --retention limits --storage file --replicas 3 --max-msgs-per-subject 1 --allow-msg-ttl --defaults
```

Required: the names, the subjects, and the retention. You can tune the other values:

- `--dupe-window` on `TRESLE_TASKS` sets how long a duplicate trigger or step enqueue is dropped.
- `--max-age` on `TRESLE_HISTORY` sets how long execution events and receipts stay.
- `--max-age` on `TRESLE_RESULTS` sets how long complete task results stay.
- Do not set `--max-age` on `TRESLE_WORKFLOWS`. A run fails when its workflow entry is missing.
- Keep result retention longer than history retention. A receipt must not outlive its result.
- `--max-age` on `TRESLE_ADVISORIES` sets how long an advisory waits for a worker.
- `TRESLE_IDEMPOTENCY` needs `--allow-msg-ttl`, which needs NATS 2.11 or later.
- `--ttl` on `TRESLE_WORKERS` sets how long a crashed worker stays in `GET /api/workers`. Keep it longer than 10 seconds.

The consumers belong to tresle. The worker creates and updates them, and they use the replicas of their stream.

## Develop

1. Start NATS: `docker compose up -d`.
2. Install: `bun install`.
3. Type-check: `bun run typecheck`.
4. Test the engine: `bun run test:rust`. The Rust tests in `packages/worker/tests` cover workflows, retries, timeouts, concurrency, the reaper, and the streams. They build tasks at runtime with closures. `tests/engine/typed.rs` covers the `Task` trait.
5. Test the TypeScript packages: `bun run test`. `tests/parity.test.ts` runs the scenarios in `tests/fixtures/parity` and compares the NATS traffic to the traces of the Rust worker and client. The other TypeScript tests cover only TypeScript behavior.
6. Test the published form of the TypeScript packages: `bun run test:packages`. It compiles and packs them, installs the tarballs in an empty project, and runs a workflow on Node.js and Bun. Run `bun run native:build` first.
7. Run the stress test: `bun run test:stress`.

All tests need NATS on `NATS_URL`, default `nats://localhost:4222`. After a change to the engine traffic, write new traces with `TRESLE_UPDATE_TRACES=1 cargo test -p tresle-worker --test parity`.

## TODO:

- [ ] scheduled tasks that work with versioning
