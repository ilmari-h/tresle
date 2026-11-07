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
  NonRetryableError,
  task,
  workflow,
  type AnyTask,
  type AnyWorkflow,
  type Client,
} from "@tresle/tasks";
import {
  consumerNames,
  ADVISORIES_STREAM,
  encodeJson,
  ensureStreams,
  HISTORY_STREAM,
  makeHeaders,
  makeTriggerHeaders,
  PLANS_STREAM,
  readHistory,
  readReceipt,
  streamModeFromEnv,
  subjects,
  TASKS_STREAM,
  type HistoryKey,
  type HistoryRecord,
  type ExecutionEvent,
} from "@tresle/tasks/internal";
import { Worker, type Logger, type Registrable, type RunningWorker } from "@tresle/worker";
import { z } from "zod";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";

let nc: NatsConnection;
let jsm: JetStreamManager;
let client: Client;
const running: RunningWorker[] = [];

beforeAll(async () => {
  client = await createClient({ servers });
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

function captureLogger(): Logger & { lines: string[] } {
  const lines: string[] = [];
  const push = (m: string, ...a: unknown[]) => lines.push([m, ...a.map(String)].join(" "));
  return { lines, info: push, warn: push, error: push };
}

async function start(items: readonly (AnyTask | AnyWorkflow)[], cfg: { ackWaitMs?: number } = {}) {
  const logger = captureLogger();
  const registrations: Registrable[] = items.map((item) =>
    item.kind === "task" ? { task: item } : { workflow: item },
  );
  const w = await new Worker({ servers, logger, ...cfg }, registrations).start();
  running.push(w);
  return { w, logger };
}

async function waitForHistory(
  runId: string,
  step: HistoryKey,
  timeoutMs = 10_000,
): Promise<HistoryRecord> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const rec = await readHistory(jsm, runId, step);
    if (rec) return rec;
    await Bun.sleep(50);
  }
  throw new Error(`no history for ${runId}#${step} after ${timeoutMs}ms`);
}

async function readEvent(runId: string, eventId: string): Promise<ExecutionEvent | undefined> {
  const stored = await jsm.streams.getMessage(HISTORY_STREAM, {
    last_by_subj: subjects.event(runId, eventId),
  });
  return stored?.json<ExecutionEvent>();
}

async function waitForEvent(
  runId: string,
  eventId: string,
  timeoutMs = 10_000,
): Promise<ExecutionEvent> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const event = await readEvent(runId, eventId);
    if (event) return event;
    await Bun.sleep(50);
  }
  throw new Error(`no event ${eventId} for ${runId} after ${timeoutMs}ms`);
}

describe("workflows", () => {
  test("a two-step workflow passes the output of step 0 to step 1", async () => {
    const id = uid();
    const seen: number[] = [];
    const sum = task({
      id: `sum-${id}`,
      input: z.object({ a: z.number(), b: z.number() }),
      run: (input) => ({ someNumber: input.a + input.b }),
    });
    const logResult = task({
      id: `log-${id}`,
      input: z.object({ someNumber: z.number() }),
      run: (input, ctx) => {
        seen.push(input.someNumber);
        ctx.info("we got " + input.someNumber);
      },
    });
    const wf = workflow({ id: `wf-${id}`, run: sum.then(logResult) });
    const { logger } = await start([wf, sum, logResult]);

    const { runId } = await client.trigger(wf, { a: 1, b: 2 });

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "completed",
      output: { someNumber: 3 },
      node: { taskId: sum.id, parentWorkflowId: wf.id, workflowPath: [wf.id] },
    });
    const receipt = await readReceipt(jsm, runId, 0);
    expect(receipt).toMatchObject({
      status: "completed",
    });
    expect(receipt).not.toHaveProperty("resultKey");
    expect(receipt).not.toHaveProperty("input");
    expect(receipt).not.toHaveProperty("output");
    expect(await waitForHistory(runId, 1)).toMatchObject({
      status: "completed",
      output: null,
      node: {
        taskId: logResult.id,
        parentWorkflowId: wf.id,
        workflowPath: [wf.id],
        parentNodeId: `${runId}:0`,
      },
    });
    const storedPlan = await jsm.streams.getMessage(PLANS_STREAM, {
      last_by_subj: subjects.plan(runId),
    });
    expect(storedPlan?.json()).toMatchObject({
      workflowId: wf.id,
      nodes: [
        { taskId: sum.id, step: 0 },
        { taskId: logResult.id, step: 1 },
      ],
    });
    expect(await waitForEvent(runId, `${runId}:${wf.id}:workflow_started`)).toMatchObject({
      type: "workflow_started",
      workflowId: wf.id,
      input: { a: 1, b: 2 },
    });
    expect(await waitForEvent(runId, `${runId}:0:1:task_started`)).toMatchObject({
      type: "task_started",
      node: { nodeId: `${runId}:0`, taskId: sum.id },
      input: { a: 1, b: 2 },
    });
    expect(await waitForEvent(runId, `${runId}:${wf.id}:workflow_completed`)).toMatchObject({
      type: "workflow_completed",
      workflowId: wf.id,
    });
    expect(seen).toEqual([3]);
    expect(logger.lines.some((l) => l.includes("we got 3"))).toBeTrue();
  });

  test("workflows compose multiple levels deep", async () => {
    const id = uid();
    const tasks = Array.from({ length: 5 }, (_, index) =>
      task({
        id: `nested-${index}-${id}`,
        input: z.object({ value: z.number() }),
        run: ({ value }) => ({ value: value + 1 }),
      }),
    );

    const level1 = workflow({ id: `level-1-${id}`, run: tasks[0]! });
    const level2 = workflow({ id: `level-2-${id}`, run: level1.then(tasks[1]!) });
    const level3 = workflow({ id: `level-3-${id}`, run: level2.then(tasks[2]!) });
    const level4 = workflow({ id: `level-4-${id}`, run: level3.then(tasks[3]!) });
    const level5 = workflow({ id: `level-5-${id}`, run: level4.then(tasks[4]!) });

    await start([level5, ...tasks]);
    const { runId } = await client.trigger(level5, { value: 0 });

    expect(level5.steps.map((step) => step.id)).toEqual(tasks.map((item) => item.id));
    expect(await client.getHistory(runId, 0)).toEqual(await readHistory(jsm, runId, 0));
    for (let step = 0; step < tasks.length; step++) {
      expect(await waitForHistory(runId, step)).toMatchObject({
        status: "completed",
        node: {
          nodeId: `${runId}:${step}`,
          taskId: tasks[step]!.id,
          parentWorkflowId: `level-${step + 1}-${id}`,
          workflowPath: Array.from(
            { length: 5 - step },
            (_, index) => `level-${step + index + 1}-${id}`,
          ).reverse(),
          ...(step > 0 ? { parentNodeId: `${runId}:${step - 1}` } : {}),
        },
      });
    }
    expect(await waitForHistory(runId, 4)).toMatchObject({ output: { value: 5 } });
  });

  test("a root registration includes repeated child workflows", async () => {
    const id = uid();
    const increment = task({
      id: `child-increment-${id}`,
      input: z.object({ value: z.number() }),
      run: ({ value }) => ({ value: value + 1 }),
    });
    const child = workflow({ id: `child-${id}`, run: increment });
    const root = workflow({ id: `root-${id}`, run: child.then(child) });
    await start([root, increment]);

    const { runId } = await client.trigger(root, { value: 0 });

    expect(await waitForHistory(runId, 1)).toMatchObject({
      status: "completed",
      output: { value: 2 },
      node: {
        taskId: increment.id,
        parentWorkflowId: child.id,
        workflowPath: [root.id, child.id],
      },
    });
  });

  test("a repeated first task does not restart its workflow", async () => {
    const id = uid();
    let calls = 0;
    const increment = task({
      id: `increment-${id}`,
      input: z.object({ value: z.number() }),
      run: ({ value }) => {
        calls++;
        return { value: value + 1 };
      },
    });
    const wf = workflow({ id: `repeat-${id}`, run: increment.then(increment).then(increment) });
    await start([wf, increment]);

    const { runId } = await client.trigger(wf, { value: 0 });

    expect(await waitForHistory(runId, 2)).toMatchObject({
      status: "completed",
      output: { value: 3 },
    });
    expect(calls).toBe(3);
  });

  test("a workflow start rejects a task that is not the registered first task", async () => {
    const id = uid();
    const first = task({ id: `expected-${id}`, input: z.object({}), run: () => {} });
    let wrongCalls = 0;
    const wrong = task({
      id: `wrong-${id}`,
      input: z.object({}),
      run: () => {
        wrongCalls++;
      },
    });
    const wf = workflow({ id: `checked-${id}`, run: first });
    await start([wf, wrong]);

    const { runId } = await client.triggerWorkflow(wf.id, wrong.id, {});
    await Bun.sleep(300);

    expect(wrongCalls).toBe(0);
    expect(await readHistory(jsm, runId, 0)).toBeUndefined();
    const info = await jsm.consumers.info(TASKS_STREAM, consumerNames.task(wrong.id));
    expect(info.num_pending + info.num_ack_pending).toBe(0);
  });

  test("the worker ignores an unregistered client workflow plan", async () => {
    const id = uid();
    const first = task({
      id: `plan-first-${id}`,
      input: z.object({ value: z.number() }),
      run: ({ value }) => ({ value: value + 1 }),
    });
    const registeredNext = task({
      id: `plan-registered-${id}`,
      input: z.object({ value: z.number() }),
      run: ({ value }) => ({ value: value + 10 }),
    });
    let unregisteredCalls = 0;
    const clientNext = task({
      id: `plan-client-${id}`,
      input: z.object({ value: z.number() }),
      run: ({ value }) => {
        unregisteredCalls++;
        return { value: value + 100 };
      },
    });
    const registered = workflow({ id: `plan-${id}`, run: first.then(registeredNext) });
    const clientDefined = workflow({ id: registered.id, run: first.then(clientNext) });
    await start([registered, first, registeredNext, clientNext]);

    const { runId } = await client.trigger(clientDefined, { value: 1 });

    expect(await waitForHistory(runId, 1)).toMatchObject({
      status: "completed",
      output: { value: 12 },
      node: { taskId: registeredNext.id },
    });
    expect(unregisteredCalls).toBe(0);
  });

  test("a step waits until a worker registers its task", async () => {
    const id = uid();
    const first = task({ id: `first-${id}`, input: z.object({}), run: () => ({ v: 1 }) });
    const second = task({
      id: `second-${id}`,
      input: z.object({ v: z.number() }),
      run: (i) => i.v + 1,
    });
    const wf = workflow({ id: `wf-${id}`, run: first.then(second) });
    await start([wf, first]);

    const { runId } = await client.trigger(wf, {});
    await waitForHistory(runId, 0);
    await Bun.sleep(500);
    expect(await readHistory(jsm, runId, 1)).toBeUndefined();
    const queued = await jsm.streams.getMessage(TASKS_STREAM, {
      last_by_subj: subjects.task(second.id),
    });
    expect(queued?.data.byteLength).toBe(0);

    await start([second]);
    expect(await waitForHistory(runId, 1)).toMatchObject({ status: "completed", output: 2 });
  });

  test("a workflow step waits for its predecessor result", async () => {
    const id = uid();
    const runId = `run-${id}`;
    const workflowId = `wf-${id}`;
    let calls = 0;
    const second = task({
      id: `second-${id}`,
      input: z.object({ value: z.number() }),
      run: () => {
        calls++;
      },
    });
    await start([second]);
    await jetstream(nc).publish(
      subjects.plan(runId),
      encodeJson({
        workflowId,
        nodes: [
          { nodeId: `${runId}:0`, step: 0, taskId: `first-${id}` },
          { nodeId: `${runId}:1`, step: 1, taskId: second.id },
        ],
      }),
      { expect: { lastSubjectSequence: 0 } },
    );
    await jetstream(nc).publish(subjects.task(second.id), new Uint8Array(), {
      msgID: `${runId}:1`,
      headers: makeHeaders({ runId, workflowId, step: 1 }),
    });

    await Bun.sleep(300);
    expect(calls).toBe(0);
    expect(await readHistory(jsm, runId, 1)).toBeUndefined();
  });
});

describe("tasks", () => {
  test("invalid task ids throw", () => {
    expect(() => task({ id: "a.b", input: z.object({}), run: () => {} })).toThrow(
      /invalid task id/,
    );
  });

  test("the heartbeat keeps a short lease alive during CPU-heavy work", async () => {
    let calls = 0;
    const cpuHeavy = task({
      id: `cpu-heavy-${uid()}`,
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
      ["bun", "run", `${import.meta.dir}/cpu-timeout-worker.ts`, taskId, servers],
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

  test("a retryable error is retried, and the run completes one time", async () => {
    let calls = 0;
    const flaky = task({
      id: `flaky-${uid()}`,
      input: z.object({}),
      retry: { initialDelayMs: 50 },
      run: () => {
        calls++;
        if (calls < 3) throw new Error("boom");
        return "ok";
      },
    });
    await start([flaky]);

    const { runId } = await client.trigger(flaky, {});

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "completed",
      output: "ok",
      attempt: 3,
    });
    expect(calls).toBe(3);
  });

  test("a NonRetryableError fails the task at once and removes the message", async () => {
    let calls = 0;
    const bad = task({
      id: `bad-${uid()}`,
      input: z.object({}),
      run: () => {
        calls++;
        throw new NonRetryableError("nope");
      },
    });
    await start([bad]);

    const { runId } = await client.trigger(bad, {});

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "failed",
      error: { name: "NonRetryableError", message: "nope" },
      attempt: 1,
    });
    await Bun.sleep(300);
    expect(calls).toBe(1);
    const info = await jsm.consumers.info(TASKS_STREAM, consumerNames.task(bad.id));
    expect(info.num_pending + info.num_ack_pending).toBe(0);
  });

  test("the last attempt records the failure", async () => {
    const always = task({
      id: `always-${uid()}`,
      input: z.object({}),
      retry: { maxAttempts: 2, initialDelayMs: 50 },
      run: () => {
        throw new Error("still broken");
      },
    });
    await start([always]);

    const { runId } = await client.trigger(always, {});

    expect(await waitForHistory(runId, 0)).toMatchObject({ status: "failed", attempt: 2 });
  });

  test("a trigger with the same run id runs the task one time", async () => {
    let calls = 0;
    const once = task({
      id: `once-${uid()}`,
      input: z.object({}),
      run: () => {
        calls++;
      },
    });
    const runId = uid();
    const a = await client.trigger(once, {}, { runId });
    const b = await client.trigger(once, {}, { runId });
    expect([a.enqueued, b.enqueued]).toEqual([true, false]);

    await start([once]);
    await waitForHistory(runId, 0);
    await Bun.sleep(300);
    expect(calls).toBe(1);
  });

  test("input that fails the schema fails the task without a retry", async () => {
    let calls = 0;
    const typed = task({
      id: `typed-${uid()}`,
      input: z.object({ n: z.number() }),
      run: () => {
        calls++;
      },
    });
    await start([typed]);
    const runId = uid();
    await jetstream(nc).publish(subjects.task(typed.id), encodeJson({ input: { n: "x" } }), {
      headers: makeTriggerHeaders(runId),
    });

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
      input: z.object({ value: z.number() }),
      run: ({ value }) => value + 1,
    });
    await start([untyped]);

    const { runId } = await client.triggerTask(untyped.id, { value: 4 });

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "completed",
      output: 5,
    });
  });

  test("a timeout aborts ctx.signal and fails the attempt", async () => {
    let aborted = false;
    const slow = task({
      id: `slow-${uid()}`,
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

describe("concurrency", () => {
  function trackedTask(id: string) {
    const stats = { running: 0, max: 0, done: 0 };
    const t = task({
      id,
      input: z.object({}),
      run: async () => {
        stats.running++;
        stats.max = Math.max(stats.max, stats.running);
        await Bun.sleep(150);
        stats.running--;
        stats.done++;
      },
    });
    return { t, stats };
  }

  async function runSix(t: ReturnType<typeof trackedTask>["t"], stats: { done: number }) {
    for (let i = 0; i < 6; i++) await client.trigger(t, {});
    const deadline = Date.now() + 10_000;
    while (stats.done < 6 && Date.now() < deadline) await Bun.sleep(25);
    expect(stats.done).toBe(6);
  }

  test("each task registration sets its own limit", async () => {
    const limited = trackedTask(`limited-${uid()}`);
    const open = trackedTask(`open-${uid()}`);
    const logger = captureLogger();
    const w = await new Worker({ servers, logger }, [
      { task: limited.t, concurrency: 1 },
      { task: open.t, concurrency: 3 },
    ]).start();
    running.push(w);

    await Promise.all([runSix(limited.t, limited.stats), runSix(open.t, open.stats)]);

    expect(limited.stats.max).toBe(1);
    expect(open.stats.max).toBe(3);
    expect(
      logger.lines.some(
        (l) => l.includes(`task:${limited.t.id} x1`) && l.includes(`task:${open.t.id} x3`),
      ),
    ).toBeTrue();
  });

  test("an invalid limit throws", () => {
    const t = task({ id: `bad-limit-${uid()}`, input: z.object({}), run: () => {} });
    expect(() => new Worker({}, [{ task: t, concurrency: 0 }])).toThrow(/concurrency/);
    expect(() => new Worker({}, [{ task: t, concurrency: 1.5 }])).toThrow(/concurrency/);
  });
});

describe("reaper", () => {
  /** Pulls and naks the next message `times` times, then makes one more pull so the server sends the advisory. */
  async function exhaust(consumerName: string, times: number) {
    const consumer = await jetstream(nc).consumers.get(TASKS_STREAM, consumerName);
    for (let i = 0; i < times; i++) {
      const m = await consumer.next({ expires: 3000 });
      expect(m).not.toBeNull();
      m!.nak();
    }
    expect(await consumer.next({ expires: 1000 })).toBeNull();
  }

  async function stopAll() {
    await Promise.all(running.splice(0).map((w) => w.stop()));
  }

  test("a worker that starts later reaps an advisory sent while no worker ran", async () => {
    const crashy = task({
      id: `crashy-${uid()}`,
      input: z.object({}),
      retry: { maxAttempts: 2 },
      run: () => {},
    });
    await start([crashy]);
    await stopAll();

    const { runId } = await client.trigger(crashy, {});
    await exhaust(consumerNames.task(crashy.id), 2);
    await Bun.sleep(300);
    expect(await readHistory(jsm, runId, 0)).toBeUndefined();

    const other = task({ id: `other-${uid()}`, input: z.object({}), run: () => {} });
    await start([other]);

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "failed",
      error: { name: "MaxDeliveriesExceeded" },
      attempt: 2,
    });
    const info = await jsm.consumers.info(TASKS_STREAM, consumerNames.task(crashy.id));
    expect(info.num_pending + info.num_ack_pending).toBe(0);
  });

  test("an exhausted first workflow task fails step 0 and the workflow", async () => {
    const id = uid();
    const step = task({
      id: `step-${id}`,
      input: z.object({}),
      retry: { maxAttempts: 2 },
      run: () => {},
    });
    const wf = workflow({ id: `wf-${id}`, run: step });
    await start([wf, step]);
    await stopAll();

    const { runId } = await client.trigger(wf, {});
    await exhaust(consumerNames.task(step.id), 2);
    const other = task({ id: `other-${id}`, input: z.object({}), run: () => {} });
    await start([other]);

    expect(await waitForHistory(runId, 0)).toMatchObject({
      status: "failed",
      error: { name: "MaxDeliveriesExceeded" },
    });
    expect(await waitForEvent(runId, `${runId}:${wf.id}:workflow_failed`)).toMatchObject({
      type: "workflow_failed",
      workflowId: wf.id,
      failedNodeId: `${runId}:0`,
    });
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
        const c = await createClient({ servers });
        await c.close();
        const t = task({ id: `noop-${uid()}`, input: z.object({}), run: () => {} });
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
      await expect(createClient({ servers })).rejects.toThrow(
        /stream TRESLE_HISTORY is not compatible/,
      );
    });
  });
});
