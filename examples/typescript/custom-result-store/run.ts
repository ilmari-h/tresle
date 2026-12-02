import { createClient, task } from "@tresle/tasks";
import { Worker, type ResultKey, type ResultStore, type TaskResult } from "@tresle/worker";
import { z } from "zod";

class MemoryResultStore implements ResultStore {
  // NOTE: this is just for the sake of example.
  // You should write your results atomically to a database instead.
  readonly results = new Map<string, TaskResult>();

  get(key: ResultKey): Promise<TaskResult | undefined> {
    return Promise.resolve(this.results.get(this.key(key)));
  }

  putIfAbsent(key: ResultKey, result: TaskResult): Promise<TaskResult> {
    const id = this.key(key);
    const existing = this.results.get(id);
    if (existing) return Promise.resolve(existing);
    this.results.set(id, result);
    return Promise.resolve(result);
  }

  private key(key: ResultKey): string {
    return `${key.projectId}:${key.runId}:${key.executionId}`;
  }
}

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const project = "examples";
const resultStore = new MemoryResultStore();
const double = task({
  id: "typescript-custom-result-store",
  version: 1,
  input: z.object({ value: z.number() }),
  run: ({ value }) => ({ value: value * 2 }),
});
const running = await new Worker({ resultStore }, [
  { project, connection: { servers }, tasks: [{ task: double }] },
]).start();
const client = await createClient({ servers, project });

try {
  const { runId } = await client.trigger(double, { value: 21 });
  const result = await waitForResult(resultStore, { projectId: project, runId, executionId: "0" });
  if (result.status === "completed") console.log(result.output);
} finally {
  await client.close();
  await running.stop();
}

async function waitForResult(store: ResultStore, key: ResultKey): Promise<TaskResult> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const result = await store.get(key);
    if (result) return result;
    await Bun.sleep(50);
  }
  throw new Error(`No custom result exists for ${key.runId}:${key.executionId}.`);
}
