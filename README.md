# trestle

Durable tasks and workflows on NATS JetStream.

- `@trestle/tasks`: define tasks and workflows, and trigger them from a client.
- `@trestle/worker`: run a worker that executes the tasks it registers.

## Use

```ts
import { createClient, task, workflow } from "@trestle/tasks";
import { worker } from "@trestle/worker";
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

export const ourWorkflow = workflow({ id: "our-workflow", run: sum.then(logResult) });

// Worker process
await worker.withConfig({ servers: "nats://localhost:4222" }).register([ourWorkflow, sum, logResult]).start();

// Client process
const client = await createClient({ servers: "nats://localhost:4222" });
await client.trigger(ourWorkflow, { a: 1, b: 2 });
```

A worker pulls only the tasks and workflows that it registers.
A workflow step stays in the stream until some worker registers its task.

Task options:

| Option | Default | Effect |
|---|---|---|
| `retry.maxAttempts` | 5 | Total attempts. Also the consumer `max_deliver`. |
| `retry.initialDelayMs`, `factor`, `maxDelayMs` | 1000, 2, 60000 | Delay before the next attempt. |
| `timeoutMs` | none | Aborts `ctx.signal` and fails the attempt. |

Throw `NonRetryableError` to fail a task with no retry.

A worker runs at most `concurrency` messages of each registered item at the same time. Set it for the items of one `register` call. The default is 10.

```ts
worker
  .register([ourWorkflow, sum])                // 10 each
  .register([logResult], { concurrency: 2 });  // 2
```

The worker has no total limit. Its maximum is the sum of the item limits, here 22, plus one reaper loop.

Worker option `pullBackoff` sets the delay after a failed pull. A pull that works resets the count.

```ts
worker.withConfig({ pullBackoff: { initialMs: 500, factor: 2, maxMs: 30_000 } }); // default
worker.withConfig({ pullBackoff: [100, 1000, 5000] }); // fixed schedule, the last entry repeats
worker.withConfig({ pullBackoff: (failures) => failures * 1000 }); // custom function
```

## JetStream layout

| Object | Use |
|---|---|
| Stream `TRESTLE_TASKS` | Work queue. Subjects `trestle.task.<id>` and `trestle.workflow.<id>`. |
| Stream `TRESTLE_HISTORY` | One record for each step on `trestle.history.<runId>.<step>`. A failed workflow start uses `<runId>.workflow`. |
| Stream `TRESTLE_ADVISORIES` | Work queue. Stores the `MAX_DELIVERIES` advisories of `TRESTLE_TASKS`. |
| Consumer `task_<id>`, `workflow_<id>` | One durable pull consumer for each registered item. |
| Consumer `reaper` on `TRESTLE_ADVISORIES` | Shared by all workers. |

Delivery is at least once. The history write uses `Nats-Expected-Last-Subject-Sequence: 0`, so the first result for a step wins.
A worker that gets a step with a history record does not run it again.
When a message reaches `max_deliver` with no result, the server stores an advisory in `TRESTLE_ADVISORIES`.
The next worker that pulls from `reaper` records `failed` and deletes the message. This works also when no worker ran at the time of the advisory.

All state is on the NATS server, and the workers keep no state.

## Streams on your NATS

The NATS owner creates and tunes the streams. Trestle does not set replicas, limits, or max age.

- The client and the worker never change a stream that exists. They check that it has the trestle subjects and the correct retention, and stop with an error if not.
- If a stream is missing and `NODE_ENV` is `development` or `test`, they create it with 1 replica and the defaults in `DEFAULT_STREAMS`.
- If a stream is missing and `NODE_ENV` has any other value, or no value, they stop with an error.

Example for a cluster of 3 nodes:

```sh
nats stream add TRESTLE_TASKS --subjects 'trestle.task.>,trestle.workflow.>' \
  --retention work --storage file --replicas 3 --dupe-window 24h --defaults
nats stream add TRESTLE_HISTORY --subjects 'trestle.history.>' \
  --retention limits --storage file --replicas 3 --max-age 7d --dupe-window 24h --defaults
nats stream add TRESTLE_ADVISORIES --subjects '$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.TRESTLE_TASKS.*' \
  --retention work --storage file --replicas 3 --max-age 7d --defaults
```

Required: the names, the subjects, and the retention. You can tune the other values:

- `--dupe-window` on `TRESTLE_TASKS` sets how long a duplicate trigger or step enqueue is dropped.
- `--max-age` on `TRESTLE_HISTORY` sets how long the step results stay.
- `--max-age` on `TRESTLE_ADVISORIES` sets how long an advisory waits for a worker.

The consumers belong to trestle. The worker creates and updates them, and they use the replicas of their stream.

## Develop

1. Start NATS: `docker compose up -d`.
2. Install: `bun install`.
3. Type-check: `bun run typecheck`.
4. Test: `bun test`. The tests need NATS on `NATS_URL`, default `nats://localhost:4222`. `bun test` sets `NODE_ENV=test`, so the tests create the streams.
5. Run the example: `bun run --cwd examples/basic worker`, then `bun run --cwd examples/basic trigger` in a second shell. The scripts set `NODE_ENV=development`.
