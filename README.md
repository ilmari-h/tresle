<div align="center">
  <img src="./logo.svg" alt="Tresle logo" width="90" />
  <h1><code>tresle</code></h1>
</div>

Tresle (a deliberate misspelling of *trestle*) is a framework for orchestrating durable workflows and background tasks.
It is built on top of NATS JetStream.

**Features:**
- Scales with your infrastructure
  - Run everything on your own infrastrucutre
  - Scale as far as needed by scaling your NATS deployment and your worker instances
- Background tasks
  - Trigger tasks from application code to run in the background
  - Trestle handles orchestration and retry logic
  - Write your tasks in either TypeScript or Rust
  - Trigger tasks using TypeScript or Rust bindings, or by calling NATS JetStream directly
- Durable workflows
  - Chain tasks into step-by-step execution logic with retry from last failed step
- Task versioning
  - Easily and safely migrate your tasks on existing deployments
- Low latency
  - Task execution starts milliseconds from invocation
- Fine-grained control over your worker fleet
  - Configure dedicated workers for specific tasks
  - E.g. you can setup a dedicated worker for CPU demanding tasks on a more powerful machine

## Use

- `@tresle/tasks`: define tasks and workflows, and trigger them from a client.
- `@tresle/worker`: run a worker that executes the tasks it registers.


```ts
import { createClient, task, workflow } from "@tresle/tasks";
import { Worker } from "@tresle/worker";
import { z } from "zod";

export const sum = task({
  id: "sum",
  input: z.object({ a: z.number(), b: z.number() }),
  run: (input) => ({ someNumber: input.a + input.b }),
});

export const logResult = task({
  id: "log-result",
  input: z.object({ someNumber: z.number() }),
  run: (input, ctx) => ctx.info("we got " + input.someNumber),
});

export const sumWorkflow = workflow({ id: "sum-workflow", run: sum });
export const ourWorkflow = workflow({ id: "our-workflow", run: sumWorkflow.then(logResult) });

// Worker process
await new Worker(
  { servers: "nats://localhost:4222" },
  [{ workflow: ourWorkflow }, { task: sum }, { task: logResult }],
).start();

// Client process
const client = await createClient({ servers: "nats://localhost:4222" });
await client.trigger(ourWorkflow, { a: 1, b: 2 });
```

A workflow can contain tasks and other workflows. Tresle checks each input and output boundary, then flattens the workflow into a task sequence. The worker registers the workflow definition, but it does not create a workflow consumer. The client sends a marked workflow-start message to the first task. The worker checks the workflow ID and first task against its registered definition before it runs the task. Later messages do not have the start marker, so a repeated first task does not restart the workflow.

Every worker that registers the first task of a workflow must also register that workflow definition.
Registering a root workflow includes its flattened child workflows. Register a child separately only when clients can trigger it directly. All worker processes that register the same workflow ID must use the same definition.

## JetStream layout

| Object | Use |
|---|---|
| Stream `TRESLE_TASKS` | Work queue for subjects `tresle.task.<id>`. |
| Stream `TRESLE_HISTORY` | One record for each step on `tresle.history.<runId>.<step>`. |
| Stream `TRESLE_ADVISORIES` | Work queue. Stores the `MAX_DELIVERIES` advisories of `TRESLE_TASKS`. |
| Consumer `task_<id>` | One durable pull consumer for each registered task. |
| Consumer `reaper` on `TRESLE_ADVISORIES` | Shared by all workers. |

Delivery is at least once. The history write uses `Nats-Expected-Last-Subject-Sequence: 0`, so the first result for a step wins.
A worker that gets a step with a history record does not run it again.
When a message reaches `max_deliver` with no result, the server stores an advisory in `TRESLE_ADVISORIES`.
The next worker that pulls from `reaper` records `failed` and deletes the message. This works also when no worker ran at the time of the advisory.

All state is on the NATS server, and the workers keep no state.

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
nats stream add TRESLE_ADVISORIES --subjects '$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.TRESLE_TASKS.*' \
  --retention work --storage file --replicas 3 --max-age 7d --defaults
```

Required: the names, the subjects, and the retention. You can tune the other values:

- `--dupe-window` on `TRESLE_TASKS` sets how long a duplicate trigger or step enqueue is dropped.
- `--max-age` on `TRESLE_HISTORY` sets how long the step results stay.
- `--max-age` on `TRESLE_ADVISORIES` sets how long an advisory waits for a worker.

The consumers belong to tresle. The worker creates and updates them, and they use the replicas of their stream.

## Examples

This Rust example has two tasks and one workflow. The binary starts a worker, triggers the workflow, and waits for the result:

```sh
cargo run -p tresle-worker --example basic
```

Run the long-running example:

```sh
docker compose up -d && bun run --cwd examples/long-running run
```

The `ideate` workflow searches the web, runs the `scrape-sources` child workflow, ranks the sources, and composes an idea. Then it runs the `render-pipeline` child workflow. The render step takes 40 seconds. The script prints a link to the run in the admin app.

The small arithmetic example uses separate worker and trigger processes:

```sh
bun run --cwd examples/basic worker
bun run --cwd examples/basic trigger
```

## Develop

1. Start NATS: `docker compose up -d`.
2. Install: `bun install`.
3. Type-check: `bun run typecheck`.
4. Test: `bun test`. The tests need NATS on `NATS_URL`, default `nats://localhost:4222`. `bun test` sets `NODE_ENV=test`, so the tests create the streams.
