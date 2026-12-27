import assert from "node:assert/strict";
import { createClient, task, workflow, type HistoryRecord } from "@tresle/tasks";
import { Worker } from "@tresle/worker";
import { unsafeSkipCheckIn } from "@tresle/worker/internal";
import { z } from "zod";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const project = `smoke-${process.pid}-${Date.now()}`;
let attempts = 0;

const greet = task({
  id: "greet",
  version: 1,
  input: z.object({ name: z.string() }),
  retry: { maxAttempts: 2, initialDelayMs: 50 },
  run: ({ name }) => {
    attempts += 1;
    if (attempts === 1) throw new Error("first attempt fails");
    return { message: `Hello, ${name}` };
  },
});
const shout = task({
  id: "shout",
  version: 1,
  input: z.object({ message: z.string() }),
  run: ({ message }) => ({ message: message.toUpperCase() }),
});
const flow = workflow({ id: "flow", run: greet.then(shout) });

const worker = await unsafeSkipCheckIn(
  new Worker({}, [
    {
      project,
      connection: { servers },
      tasks: [{ workflow: flow }, { task: greet }, { task: shout }],
    },
  ]),
).start();
const client = await createClient({ servers, project });
const { runId } = await client.trigger(flow, { name: "Ada" });

const deadline = Date.now() + 20_000;
let record: HistoryRecord | null | undefined;
do {
  await new Promise((resolve) => setTimeout(resolve, 100));
  record = await client.getHistory(runId, 1);
} while (record?.status !== "completed" && Date.now() < deadline);

assert.equal(record?.status, "completed");
assert.deepEqual(record.output, { message: "HELLO, ADA" });
assert.equal(attempts, 2);
// @ts-expect-error `name` must be a string.
await assert.rejects(client.trigger(greet, { name: 1 }), { name: "InputValidationError" });

await client.close();
await worker.stop();
const runtime = process.versions.bun ? `bun ${process.versions.bun}` : `node ${process.version}`;
console.log(`ok: ${runtime}`);

setTimeout(() => {
  console.error("the process is still alive 5 seconds after stop()");
  process.exit(1);
}, 5000).unref();
