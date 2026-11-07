<div align="center">
  <img src="./logo.svg" alt="Tresle logo" width="90" />
  <h1><code>tresle</code></h1>
</div>

Tresle (a deliberate misspelling of *trestle*) is solution for durable workflows and background tasks that you can self-host.
It is built on top of NATS JetStream.

**Features:**
- Easy to self-host and run on your existing infra
  - Scale as far as needed by scaling your NATS deployment and your worker instances
  - API keys, environment variables and other secrets never have to leave your network
- Background tasks
  - Trigger tasks from application code to run in the background
    - You can use Rust or TypeScript bindings, or by calling NATS JetStream directly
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
  input: z.object({ orderId: z.string() }),
  run: ({ orderId }) => commerceApi.getOrder(orderId),
});

export const reserveInventory = task({
  id: "reserve-inventory",
  input: order,
  run: async (input) => ({
    ...input,
    ...(await warehouseApi.reserve(input.orderId, input.items)),
  }),
});

export const sendConfirmation = task({
  id: "send-confirmation",
  input: reservedOrder,
  run: (input) => emailApi.sendConfirmation(input.customerEmail, input.orderId),
});

// The snippet omits the mock API clients.
export const fulfillOrder = workflow({
  id: "fulfill-order",
  run: fetchOrder.then(reserveInventory).then(sendConfirmation),
});

// Worker process
await new Worker(
  { servers: "nats://localhost:4222" },
  [
    { workflow: fulfillOrder },
    { task: fetchOrder },
    { task: reserveInventory },
    { task: sendConfirmation },
  ],
).start();

// Client process
const client = await createClient({ servers: "nats://localhost:4222" });
await client.trigger(fulfillOrder, { orderId: "order-1042" });
```

### Rust

The `tresle-worker` crate includes task and workflow definitions, the worker, and the client. Task dependencies are explicit. Use `()` for a task without dependencies, or pass a cloneable process-local handle such as an `Arc` or database pool.

```rust
use serde::{Deserialize, Serialize};
use tresle_worker::{Client, Task, TaskContext, TaskError, Worker, WorkerConfig, Workflow};

#[derive(Clone, Deserialize, Serialize)]
struct AddInput { a: i64, b: i64 }

#[derive(Clone, Serialize)]
struct AddOutput { value: i64 }

async fn add(
    (): (),
    input: AddInput,
    _context: TaskContext,
) -> Result<AddOutput, TaskError> {
    Ok(AddOutput { value: input.a + input.b })
}

let config = WorkerConfig::default();
let add = Task::new("add", (), add)?;
let workflow = Workflow::new("add-workflow", add.reference())?;
let workflow_to_trigger = workflow.clone();

let running = Worker::new(
    config.clone(),
    vec![workflow.registration(), add.registration(10)],
).start().await?;

let client = Client::connect(config).await?;
client.trigger(&workflow_to_trigger, AddInput { a: 1, b: 2 }).await?;
```

See the complete runnable [Rust example](./examples/rust/src/main.rs).

### NATS JetStream

Any JetStream client can invoke a registered task. Publish the input envelope to the task subject with a run ID and unique message ID. Wait for the JetStream publish acknowledgement. Its `duplicate` field tells you whether the server accepted a new run.

```text
subject: tresle.task.sum

headers:
  Nats-Msg-Id: run-123:0
  Tresle-Run-Id: run-123

payload:
  {"input":{"a":1,"b":2}}
```

To start a registered workflow, publish to its first task subject. Add the workflow ID and the explicit workflow-start marker. The worker stores the immutable run plan before it executes the first task.

```text
subject: tresle.task.sum

headers:
  Nats-Msg-Id: run-123:0
  Tresle-Run-Id: run-123
  Tresle-Workflow: our-workflow
  Tresle-Workflow-Start: true

payload:
  {"input":{"a":1,"b":2}}
```

## JetStream layout

| Object | Use |
|---|---|
| Stream `TRESLE_TASKS` | Work queue for subjects `tresle.task.<id>`. |
| Stream `TRESLE_HISTORY` | Execution events and one terminal receipt for each task execution. |
| Stream `TRESLE_RESULTS` | Complete task inputs and outputs or failure reasons. |
| Stream `TRESLE_PLANS` | One immutable workflow plan for each run. |
| Stream `TRESLE_ADVISORIES` | Work queue. Stores the `MAX_DELIVERIES` advisories of `TRESLE_TASKS`. |
| Consumer `task_<id>` | One durable pull consumer for each registered task. |
| Consumer `reaper` on `TRESLE_ADVISORIES` | Shared by all workers. |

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
nats stream add TRESLE_PLANS --subjects 'tresle.plan.>' \
  --retention limits --storage file --replicas 3 --max-age 8d --dupe-window 24h --defaults
nats stream add TRESLE_ADVISORIES --subjects '$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.TRESLE_TASKS.*' \
  --retention work --storage file --replicas 3 --max-age 7d --defaults
```

Required: the names, the subjects, and the retention. You can tune the other values:

- `--dupe-window` on `TRESLE_TASKS` sets how long a duplicate trigger or step enqueue is dropped.
- `--max-age` on `TRESLE_HISTORY` sets how long execution events and receipts stay.
- `--max-age` on `TRESLE_RESULTS` sets how long complete task results stay.
- `--max-age` on `TRESLE_PLANS` sets how long workers can resolve workflow steps. Keep plans longer than task messages can remain active.
- Keep result retention longer than history retention. A receipt must not outlive its result.
- `--max-age` on `TRESLE_ADVISORIES` sets how long an advisory waits for a worker.

The consumers belong to tresle. The worker creates and updates them, and they use the replicas of their stream.

## Examples

This Rust example has two tasks and one workflow. The binary starts a worker, triggers the workflow, and waits for the result:

```sh
cargo run -p tresle-example-rust
```

Run the long-running example:

```sh
docker compose up -d && bun run --cwd examples/typescript/long-running run
```

The `ideate` workflow searches the web, runs the `scrape-sources` child workflow, ranks the sources, and composes an idea. Then it runs the `render-pipeline` child workflow. The render step takes 40 seconds. The script prints a link to the run in the admin app.

Run the order example in two processes:

```sh
bun run --cwd examples/typescript/basic worker
bun run --cwd examples/typescript/basic trigger
```

## Develop

1. Start NATS: `docker compose up -d`.
2. Install: `bun install`.
3. Type-check: `bun run typecheck`.
4. Test the engine: `bun run test:rust`. The Rust tests in `packages/worker/tests` cover workflows, retries, timeouts, concurrency, the reaper, and the streams.
5. Test the TypeScript packages: `bun run test`. `tests/parity.test.ts` runs the scenarios in `tests/fixtures/parity` and compares the NATS traffic to the traces of the Rust worker and client. The other TypeScript tests cover only TypeScript behavior.
6. Run the stress test: `bun run test:stress`.

All tests need NATS on `NATS_URL`, default `nats://localhost:4222`. After a change to the engine traffic, write new traces with `TRESLE_UPDATE_TRACES=1 cargo test -p tresle-worker --test parity`.
