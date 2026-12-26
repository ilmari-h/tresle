// Behavior that exists only in the TypeScript packages: Standard Schema validation, the TS client
// API, AbortSignal, the JS thread under the NAPI bridge, and the TS stream helpers. The engine
// behavior is tested in packages/worker/tests, and parity.test.ts proves the TS worker and client
// produce the same NATS traffic as the Rust ones.
import { afterAll, afterEach, beforeAll, describe, expect, test } from "bun:test";
import {
  jetstream,
  jetstreamManager,
  type JetStreamManager,
  type StreamConfig,
} from "@nats-io/jetstream";
import { connect, nanos, nuid, type NatsConnection } from "@nats-io/transport-node";
import {
  createClient,
  task,
  workflow,
  type AnyTask,
  type AnyWorkflow,
  type Client,
} from "@tresle/tasks";
import {
  ADVISORIES_STREAM,
  consumers,
  ensureStreams,
  HISTORY_STREAM,
  makeTriggerHeaders,
  msgIds,
  readHistory,
  streamModeFromEnv,
  subjects,
  workflowVersion,
  type HistoryKey,
  type HistoryRecord,
} from "@tresle/tasks/internal";
import { unsafeSkipCheckIn } from "@tresle/worker/internal";
import {
  Worker,
  type Registrable,
  type ResultKey,
  type ResultStore,
  type RunningWorker,
  type TaskResult,
} from "@tresle/worker";
import { z } from "zod";
import protocol from "./fixtures/protocol.json";

const testWorker = (...args: ConstructorParameters<typeof Worker>) =>
  unsafeSkipCheckIn(new Worker(...args));

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const project = "test";

let nc: NatsConnection;
let jsm: JetStreamManager;
let client: Client;
const running: RunningWorker[] = [];

beforeAll(async () => {
  client = await createClient({ servers, project });
  nc = await connect({ servers });
  jsm = await jetstreamManager(nc);
});

afterEach(async () => {
  await Promise.all(running.splice(0).map((w) => w.stop()));
});

afterAll(async () => {
  await client.close();
  await nc.drain();
});

const uid = () => nuid.next().slice(-10).toLowerCase();

async function start(items: readonly (AnyTask | AnyWorkflow)[], cfg: { ackWaitMs?: number } = {}) {
  const registrations: Registrable[] = items.map((item) =>
    item.kind === "task" ? { task: item } : { workflow: item },
  );
  const w = await testWorker(cfg, [
    { project, connection: { servers }, tasks: registrations },
  ]).start();
  running.push(w);
  return w;
}

async function waitForHistory(
  runId: string,
  step: HistoryKey,
  timeoutMs = 10_000,
  projectId = project,
): Promise<HistoryRecord> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const rec = await readHistory(jsm, projectId, runId, step);
    if (rec) return rec;
    await Bun.sleep(50);
  }
  throw new Error(`no history for ${projectId}:${runId}#${step} after ${timeoutMs}ms`);
}

describe("tasks", () => {
  test("invalid task ids throw", () => {
    expect(() => task({ id: "a.b", version: 1, input: z.object({}), run: () => {} })).toThrow(
      /invalid task id/,
    );
  });

  test("invalid task versions throw", () => {
    for (const version of [0, -1, 1.5, 2 ** 32]) {
      expect(() => task({ id: "v", version, input: z.object({}), run: () => {} })).toThrow(
        /version must be an integer/,
      );
    }
  });

  test("a worker runs only the task version that it registers", async () => {
    const v2 = task({
      id: `versioned-${uid()}`,
      version: 2,
      input: z.object({ value: z.number() }),
      run: ({ value }) => value * 2,
    });
    await start([v2]);

    const old = await client.triggerTask(v2.id, 1, { value: 1 });
    const { runId } = await client.trigger(v2, { value: 4 });

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "completed",
      output: 8,
      node: { taskId: v2.id, taskVersion: 2 },
    });
    expect(await readHistory(jsm, project, old.runId, 0)).toBeUndefined();
  });

  test("the heartbeat keeps a short lease alive during CPU-heavy work", async () => {
    let calls = 0;
    const cpuHeavy = task({
      id: `cpu-heavy-${uid()}`,
      version: 1,
      input: z.object({}),
      timeoutMs: 5000,
      run: () => {
        calls++;
        const deadline = performance.now() + 2500;
        let checksum = 2166136261;
        let iterations = 0;
        while (performance.now() < deadline) {
          checksum = Math.imul(checksum ^ iterations, 16777619);
          iterations++;
        }
        return { checksum, iterations };
      },
    });
    await start([cpuHeavy], { ackWaitMs: 900 });

    const { runId } = await client.trigger(cpuHeavy, {});

    const record = await waitForHistory(runId, 0);
    expect(record).toMatchObject({ status: "completed", attempt: 1 });
    expect(
      record.status === "completed" && (record.output as { iterations: number }).iterations,
    ).toBeGreaterThan(1_000_000);
    expect(calls).toBe(1);
  });

  test("a task timeout stops heartbeats for an infinite CPU loop", async () => {
    const taskId = `cpu-timeout-${uid()}`;
    const proc = Bun.spawn(
      ["bun", "run", `${import.meta.dir}/cpu-timeout-worker.ts`, project, taskId, servers],
      {
        stdout: "pipe",
        stderr: "inherit",
      },
    );
    const reader = proc.stdout.pipeThrough(new TextDecoderStream()).getReader();
    let buffered = "";
    const waitForLine = async (expected: string) => {
      while (true) {
        const newline = buffered.indexOf("\n");
        if (newline >= 0) {
          const line = buffered.slice(0, newline);
          buffered = buffered.slice(newline + 1);
          if (line === expected) return;
          continue;
        }
        const { value, done } = await reader.read();
        if (done) throw new Error(`CPU worker exited before ${expected}`);
        buffered += value;
      }
    };

    try {
      await waitForLine("CPU-READY");
      const rescue = task({
        id: taskId,
        version: 1,
        input: z.object({}),
        timeoutMs: 1000,
        retry: { maxAttempts: 3 },
        run: () => "rescued",
      });
      const { runId } = await client.trigger(rescue, {});
      await waitForLine("CPU-START");
      await start([rescue], { ackWaitMs: 500 });

      expect(await waitForHistory(runId, 0)).toMatchObject({
        status: "completed",
        output: "rescued",
        attempt: 2,
      });
    } finally {
      proc.kill();
      await proc.exited;
    }
  });

  test("input that fails the schema fails the task without a retry", async () => {
    let calls = 0;
    const typed = task({
      id: `typed-${uid()}`,
      version: 1,
      input: z.object({ n: z.number() }),
      run: () => {
        calls++;
      },
    });
    await start([typed]);
    const runId = uid();
    await jetstream(nc).publish(
      subjects.task(project, typed.id, typed.version),
      JSON.stringify({ input: { n: "x" } }),
      {
        headers: makeTriggerHeaders(runId),
      },
    );

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "failed",
      error: { name: "InputValidationError" },
      attempt: 1,
    });
    expect(calls).toBe(0);
  });

  test("the client validates input before it publishes", async () => {
    const typed = task({
      id: `typed2-${uid()}`,
      version: 1,
      input: z.object({ n: z.number() }),
      run: () => {},
    });
    await expect(client.trigger(typed, { n: "x" as unknown as number })).rejects.toThrow(
      /invalid input/,
    );
  });

  test("the client triggers a task by ID without a local schema", async () => {
    const untyped = task({
      id: `untyped-${uid()}`,
      version: 1,
      input: z.object({ value: z.number() }),
      run: ({ value }) => value + 1,
    });
    await start([untyped]);

    const { runId } = await client.triggerTask(untyped.id, untyped.version, { value: 4 });

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "completed",
      output: 5,
    });
    expect(await client.getHistory(runId, 0)).toEqual(await readHistory(jsm, project, runId, 0));
  });

  test("a timeout aborts ctx.signal and fails the attempt", async () => {
    let aborted = false;
    const slow = task({
      id: `slow-${uid()}`,
      version: 1,
      input: z.object({}),
      timeoutMs: 200,
      retry: { maxAttempts: 1 },
      run: (_i, ctx) =>
        new Promise<void>((resolve) => {
          ctx.signal.addEventListener("abort", () => {
            aborted = true;
            resolve();
          });
        }),
    });
    await start([slow]);

    const { runId } = await client.trigger(slow, {});

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "failed",
      error: { name: "TimeoutError" },
    });
    expect(aborted).toBeTrue();
  });
});

describe("workflows", () => {
  test("the workflow version matches the shared fixture", () => {
    expect(workflowVersion(protocol.workflowSteps)).toBe(protocol.workflowVersion);
    const { projectId, runId, step } = protocol;
    expect(subjects.workflow(projectId, protocol.workflowId, protocol.workflowVersion)).toBe(
      protocol.subjects.workflow,
    );
    expect(subjects.task(projectId, protocol.taskId, protocol.taskVersion)).toBe(
      protocol.subjects.task,
    );
    expect(subjects.history(projectId, runId, step)).toBe(protocol.subjects.history);
    expect(subjects.result({ projectId, runId, executionId: String(step) })).toBe(
      protocol.subjects.result,
    );
    expect(consumers.task(projectId, protocol.taskId, protocol.taskVersion)).toBe(
      protocol.consumers.task,
    );
    expect(subjects.event(projectId, runId, `${runId}:${step}:1:task_started`)).toBe(
      protocol.subjects.event,
    );
    expect(msgIds.step(projectId, runId, step)).toBe(protocol.messageIds.step);
    expect(subjects.idempotency(projectId, protocol.taskId, protocol.idempotencyKey)).toBe(
      protocol.subjects.idempotency,
    );
  });

  test("the workflow version changes with the order and the task versions", () => {
    const make = (id: string, version: number) =>
      task({ id, version, input: z.number(), run: (n) => n });
    const [a, b, b2] = [make("a", 1), make("b", 1), make("b", 2)];
    const version = (run: Parameters<typeof workflow>[0]["run"]) =>
      workflow({ id: "wf", run }).version;
    expect(version(a.then(b))).toBe(version(a.then(b)));
    expect(version(a.then(b))).not.toBe(version(b.then(a)));
    expect(version(a.then(b))).not.toBe(version(a.then(b2)));
  });

  test("the client triggers only a workflow version that a worker registers", async () => {
    const make = (name: string, add: number) =>
      task({ id: `${name}-${uid()}`, version: 1, input: z.number(), run: (n) => n + add });
    const first = make("first", 1);
    const registered = workflow({ id: `wf-${uid()}`, run: first.then(make("next", 10)) });
    const other = workflow({ id: registered.id, run: first.then(make("other", 100)) });
    await start([registered, first, ...registered.steps.slice(1)]);

    await expect(client.trigger(other, 1)).rejects.toThrow(/is not registered/);
    await expect(client.triggerWorkflow(other.id, other.version, 1)).rejects.toThrow(
      /is not registered/,
    );

    const { runId } = await client.triggerWorkflow(registered.id, registered.version, 1);
    expect(await waitForHistory(runId, 1)).toMatchObject({
      status: "completed",
      output: 12,
      node: { workflowVersion: registered.version },
    });
  });
});

describe("worker", () => {
  test("a custom result store crosses the native bridge", async () => {
    const values = new Map<string, TaskResult>();
    const reads: ResultKey[] = [];
    const writes: ResultKey[] = [];
    const keyOf = (key: ResultKey) => `${key.runId}:${key.executionId}`;
    const resultStore: ResultStore = {
      async get(key) {
        reads.push(key);
        return values.get(keyOf(key));
      },
      async putIfAbsent(key, result) {
        writes.push(key);
        const id = keyOf(key);
        const existing = values.get(id);
        if (existing) return existing;
        values.set(id, result);
        return result;
      },
      async delete(key) {
        values.delete(keyOf(key));
      },
    };
    const storeProject = `store-${uid()}`;
    const storeClient = await createClient({ servers, project: storeProject });
    const custom = task({
      id: `custom-store-${uid()}`,
      version: 1,
      input: z.object({ value: z.number() }),
      run: ({ value }) => ({ value: value * 2 }),
    });
    const worker = await testWorker({}, [
      {
        project: storeProject,
        connection: { servers },
        resultStore,
        tasks: [{ task: custom }],
      },
    ]).start();
    running.push(worker);

    const { runId } = await storeClient.trigger(custom, { value: 6 });
    const deadline = Date.now() + 10_000;
    while (!values.has(`${runId}:0`) && Date.now() < deadline) await Bun.sleep(25);

    expect(reads).toContainEqual({ projectId: storeProject, runId, executionId: "0" });
    expect(writes).toContainEqual({ projectId: storeProject, runId, executionId: "0" });
    expect(values.get(`${runId}:0`)).toMatchObject({
      status: "completed",
      input: { value: 6 },
      output: { value: 12 },
      attempt: 1,
    });
    await storeClient.close();
  });

  test("an invalid limit throws", () => {
    const t = task({ id: `bad-limit-${uid()}`, version: 1, input: z.object({}), run: () => {} });
    const worker = (concurrency: number) =>
      new Worker({}, [{ project, connection: { servers }, tasks: [{ task: t, concurrency }] }]);
    expect(() => worker(0)).toThrow(/concurrency/);
    expect(() => worker(1.5)).toThrow(/concurrency/);
  });

  test("an invalid global task timeout throws", async () => {
    const t = task({ id: `bad-timeout-${uid()}`, version: 1, input: z.object({}), run: () => {} });
    for (const globalTaskTimeoutMs of [0, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
      const worker = new Worker({ globalTaskTimeoutMs }, [
        { project, connection: { servers }, tasks: [{ task: t }] },
      ]);
      await expect(worker.start()).rejects.toThrow(/globalTaskTimeoutMs/);
    }
  });

  test("an invalid project ID throws", () => {
    const t = task({ id: `bad-project-${uid()}`, version: 1, input: z.object({}), run: () => {} });
    for (const id of ["", "a_b", "a.b", "p".repeat(65)]) {
      expect(
        () => new Worker({}, [{ project: id, connection: { servers }, tasks: [{ task: t }] }]),
      ).toThrow(/invalid project id/);
    }
  });

  test("a task ID is unique in a project, not across projects", () => {
    const t = task({ id: `dup-${uid()}`, version: 1, input: z.object({}), run: () => {} });
    const connection = { servers };
    expect(
      () => new Worker({}, [{ project: "alpha", connection, tasks: [{ task: t }, { task: t }] }]),
    ).toThrow(/duplicate task id/);
    expect(
      () =>
        new Worker({}, [
          { project: "alpha", connection, tasks: [{ task: t }] },
          { project: "alpha", connection, tasks: [] },
        ]),
    ).toThrow(/duplicate project/);
    new Worker({}, [
      { project: "alpha", connection, tasks: [{ task: t }] },
      { project: "beta", connection, tasks: [{ task: t }] },
    ]);
  });

  test("one worker serves two projects with the same task ID", async () => {
    const id = `shared-${uid()}`;
    const make = (add: number) =>
      task({
        id,
        version: 1,
        input: z.number(),
        run: (n, ctx) => ({ project: ctx.projectId, value: n + add }),
      });
    const [inAlpha, inBeta] = [make(1), make(100)];
    const worker = await testWorker({}, [
      { project: "alpha", connection: { servers }, tasks: [{ task: inAlpha }] },
      { project: "beta", connection: { servers }, tasks: [{ task: inBeta }] },
    ]).start();
    running.push(worker);
    const alpha = await createClient({ servers, project: "alpha" });
    const beta = await createClient({ servers, project: "beta" });
    try {
      const inA = await alpha.trigger(inAlpha, 1);
      const inB = await beta.trigger(inBeta, 1);
      expect(inA.enqueued).toBeTrue();
      expect(inB.enqueued).toBeTrue();

      expect(await waitForHistory(inA.runId, 0, 10_000, "alpha")).toMatchObject({
        status: "completed",
        output: { project: "alpha", value: 2 },
      });
      expect(await waitForHistory(inB.runId, 0, 10_000, "beta")).toMatchObject({
        status: "completed",
        output: { project: "beta", value: 101 },
      });
      expect(await alpha.getHistory(inA.runId, 0)).toMatchObject({
        output: { project: "alpha" },
      });
      expect(await beta.getHistory(inB.runId, 0)).toMatchObject({ output: { project: "beta" } });
    } finally {
      await alpha.close();
      await beta.close();
    }
  });
});

describe("idempotency", () => {
  function counting(idempotency: Parameters<typeof task>[0]["idempotency"]) {
    const calls: unknown[] = [];
    const counted = task({
      id: `idem-${uid()}`,
      version: 1,
      input: z.object({ orderId: z.string(), n: z.number() }),
      idempotency,
      run: (input) => {
        calls.push(input);
        return input.n;
      },
    });
    return { counted, calls };
  }

  test("an invalid ttl throws", () => {
    for (const ttl of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() =>
        task({
          id: "idem-bad",
          version: 1,
          input: z.object({}),
          idempotency: { ttl, key: "k" },
          run: () => {},
        }),
      ).toThrow(/idempotency.ttl/);
    }
  });

  test("the same key gives the same run ID and one run", async () => {
    const { counted, calls } = counting({ ttl: 60_000, key: "nightly" });
    await start([counted]);

    const first = await client.trigger(counted, { orderId: "a", n: 1 });
    const second = await client.trigger(counted, { orderId: "b", n: 2 });

    expect(first.enqueued).toBeTrue();
    expect(second).toEqual({ runId: first.runId, enqueued: false });
    expect(await waitForHistory(first.runId, 0)).toMatchObject({ status: "completed", output: 1 });
    await Bun.sleep(500);
    expect(calls).toHaveLength(1);
  });

  test("a key function of the input selects the run", async () => {
    const { counted, calls } = counting({ ttl: 60_000, key: (input) => input.orderId });
    await start([counted]);

    const first = await client.trigger(counted, { orderId: "o-1", n: 1 });
    const same = await client.trigger(counted, { orderId: "o-1", n: 2 });
    const other = await client.trigger(counted, { orderId: "o-2", n: 3 });

    expect(same).toEqual({ runId: first.runId, enqueued: false });
    expect(other.enqueued).toBeTrue();
    expect(other.runId).not.toBe(first.runId);
    expect(await waitForHistory(first.runId, 0)).toMatchObject({ output: 1 });
    expect(await waitForHistory(other.runId, 0)).toMatchObject({ output: 3 });
    await Bun.sleep(500);
    expect(calls).toHaveLength(2);
  });

  test("the same key starts a new run after the ttl", async () => {
    const { counted, calls } = counting({ ttl: 1000, key: "short" });
    await start([counted]);

    const first = await client.trigger(counted, { orderId: "a", n: 1 });
    await waitForHistory(first.runId, 0);
    await Bun.sleep(2500);
    const second = await client.trigger(counted, { orderId: "a", n: 2 });

    expect(second.enqueued).toBeTrue();
    expect(second.runId).not.toBe(first.runId);
    expect(await waitForHistory(second.runId, 0)).toMatchObject({ output: 2 });
    expect(calls).toHaveLength(2);
  });

  test("the key is unique in a project, not across projects", async () => {
    const { counted, calls } = counting({ ttl: 60_000, key: "shared" });
    const [alphaProject, betaProject] = [`idem-a-${uid()}`, `idem-b-${uid()}`];
    const worker = await testWorker({}, [
      { project: alphaProject, connection: { servers }, tasks: [{ task: counted }] },
      { project: betaProject, connection: { servers }, tasks: [{ task: counted }] },
    ]).start();
    running.push(worker);
    const alpha = await createClient({ servers, project: alphaProject });
    const beta = await createClient({ servers, project: betaProject });
    try {
      const inA = await alpha.trigger(counted, { orderId: "a", n: 1 });
      const inB = await beta.trigger(counted, { orderId: "a", n: 2 });

      expect(inA.enqueued).toBeTrue();
      expect(inB.enqueued).toBeTrue();
      expect(inB.runId).not.toBe(inA.runId);
      expect(await waitForHistory(inA.runId, 0, 10_000, alphaProject)).toMatchObject({
        output: 1,
      });
      expect(await waitForHistory(inB.runId, 0, 10_000, betaProject)).toMatchObject({
        output: 2,
      });
      expect(calls).toHaveLength(2);
    } finally {
      await alpha.close();
      await beta.close();
    }
  });
});

describe("streams", () => {
  async function withHistoryConfig(change: Partial<StreamConfig>, body: () => Promise<void>) {
    const original = (await jsm.streams.info(HISTORY_STREAM)).config;
    await jsm.streams.update(HISTORY_STREAM, { ...original, ...change });
    try {
      await body();
    } finally {
      await jsm.streams.update(HISTORY_STREAM, original);
    }
  }

  test("the client and the worker do not change a stream that exists", async () => {
    const threeDays = nanos(3 * 24 * 60 * 60 * 1000);
    await withHistoryConfig(
      { max_age: threeDays, subjects: ["tresle.history.>", "ops.extra.>"] },
      async () => {
        const c = await createClient({ servers, project });
        await c.close();
        const t = task({ id: `noop-${uid()}`, version: 1, input: z.object({}), run: () => {} });
        await start([t]);

        const cfg = (await jsm.streams.info(HISTORY_STREAM)).config;
        expect(cfg.max_age).toBe(threeDays);
        expect(cfg.subjects).toEqual(["tresle.history.>", "ops.extra.>"]);
      },
    );
  });

  test("a missing stream is created only in create mode", async () => {
    await jsm.streams.delete(ADVISORIES_STREAM);
    await expect(ensureStreams(jsm, "require")).rejects.toThrow(
      /stream TRESLE_ADVISORIES does not exist/,
    );
    await ensureStreams(jsm, "create");
    expect((await jsm.streams.info(ADVISORIES_STREAM)).config.subjects).toEqual([
      subjects.maxDeliveriesAdvisory,
    ]);
  });

  test("NODE_ENV selects the mode", () => {
    const original = process.env.NODE_ENV;
    try {
      for (const [env, mode] of [
        ["development", "create"],
        ["test", "create"],
        ["production", "require"],
        [undefined, "require"],
      ] as const) {
        if (env === undefined) delete process.env.NODE_ENV;
        else process.env.NODE_ENV = env;
        expect(streamModeFromEnv()).toBe(mode);
      }
    } finally {
      process.env.NODE_ENV = original;
    }
  });

  test("a stream without the tresle subjects is rejected", async () => {
    await withHistoryConfig({ subjects: ["ops.other.>"] }, async () => {
      await expect(createClient({ servers, project })).rejects.toThrow(
        /stream TRESLE_HISTORY is not compatible/,
      );
    });
  });
});
