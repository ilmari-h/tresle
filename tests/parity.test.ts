// Runs the shared scenarios in tests/fixtures/parity with the TypeScript worker and client, and
// compares the NATS traffic to the traces that packages/worker/tests/parity.rs writes for Rust.
import { expect, test } from "bun:test";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";
import { connect, nuid, type Msg, type NatsConnection } from "@nats-io/transport-node";
import {
  createClient,
  NonRetryableError,
  task,
  workflow,
  type AnyTask,
  type AnyWorkflow,
} from "@tresle/tasks";
import { readHistory, TASKS_STREAM } from "@tresle/tasks/internal";
import { unsafeSkipCheckIn } from "@tresle/worker/internal";
import { Worker, type Logger, type Registrable } from "@tresle/worker";
import { z } from "zod";
import scenarios from "./fixtures/parity/scenarios.json";

const testWorker = (...args: ConstructorParameters<typeof Worker>) =>
  unsafeSkipCheckIn(new Worker(...args));

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const quiet: Logger = { info() {}, warn() {}, error() {} };

type Behavior = "add_one" | "double" | "fail_times" | "fail_non_retryable" | "sleep_past_timeout";

interface TaskSpec {
  name: string;
  behavior: Behavior;
  times?: number;
  retry?: { maxAttempts?: number; initialDelayMs?: number };
  timeoutMs?: number;
}

interface Scenario {
  name: string;
  tasks: TaskSpec[];
  workflows?: { name: string; steps: string[] }[];
  target: string;
  input: number;
  duplicate?: boolean;
}

type Entry = Record<string, unknown>;

const duplicateIdempotency = { ttl: 60_000, key: "duplicate" };

function makeTask(spec: TaskSpec, suffix: string, idempotent: boolean): AnyTask {
  return task({
    id: `${spec.name}${suffix}`,
    version: 1,
    input: z.number(),
    retry: spec.retry,
    timeoutMs: spec.timeoutMs,
    idempotency: idempotent ? duplicateIdempotency : undefined,
    run: (n, ctx) => {
      switch (spec.behavior) {
        case "add_one":
          return n + 1;
        case "double":
          return n * 2;
        case "fail_times":
          if (ctx.attempt <= spec.times!) throw new Error("boom");
          return n;
        case "fail_non_retryable":
          throw new NonRetryableError("nope");
        case "sleep_past_timeout":
          return new Promise<number>((resolve) =>
            ctx.signal.addEventListener("abort", () => resolve(n)),
          );
      }
    },
  });
}

function maskTimes(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(maskTimes);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value).map(([key, inner]) => [key, key === "at" ? "$AT" : maskTimes(inner)]),
    );
  }
  return value;
}

interface Captured {
  subject: string;
  reply: string | undefined;
  headers: Msg["headers"];
  body: string;
}

const capture = (msg: Msg): Captured => ({
  subject: msg.subject,
  reply: msg.reply,
  headers: msg.headers,
  body: msg.string(),
});

/** Mirrors `normalize` in parity.rs. */
function normalize(
  msg: Captured,
  suffix: string,
  versions: string[],
  runId: string,
): Entry | undefined {
  const delivery = msg.reply?.startsWith("$JS.ACK.") ?? false;
  if (!msg.subject.includes(suffix) || delivery) return undefined;
  const body = msg.body;
  let entry: Entry;
  const ackPrefix = `$JS.ACK.${TASKS_STREAM}.`;
  if (msg.subject.startsWith(ackPrefix)) {
    if (body.startsWith("+WPI")) return undefined;
    const [ack, delivered] = msg.subject.slice(ackPrefix.length).split(".");
    entry = { ack, delivery: Number(delivered), body };
  } else if (msg.subject.startsWith("tresle.")) {
    const headers: Record<string, string> = {};
    for (const name of msg.headers?.keys() ?? []) {
      headers[name] = msg.headers!.values(name).join(",");
    }
    let parsed: unknown = null;
    if (body !== "") {
      try {
        parsed = JSON.parse(body);
      } catch {
        parsed = body;
      }
    }
    if (msg.subject.startsWith("tresle.idempotency.")) parsed = "$RUN_ID";
    entry = { subject: msg.subject, headers, body: maskTimes(parsed) };
  } else {
    return undefined;
  }
  let text = JSON.stringify(entry);
  for (const version of versions) text = text.replaceAll(version, "$WORKFLOW_VERSION");
  text = text.replaceAll(runId, "$RUN_ID");
  return JSON.parse(text.replaceAll(suffix, "")) as Entry;
}

const sortKey = (entry: Entry) => (entry.subject as string) ?? `ack ${entry.ack as string}`;

async function trace(scenario: Scenario, nc: NatsConnection, jsm: JetStreamManager) {
  const suffix = `-${nuid.next().slice(-10).toLowerCase()}`;
  const project = `project${suffix}`;
  const parts = new Map<string, AnyTask | AnyWorkflow>();
  const idempotent = (name: string) => scenario.duplicate === true && name === scenario.target;
  for (const spec of scenario.tasks) {
    parts.set(spec.name, makeTask(spec, suffix, idempotent(spec.name)));
  }
  for (const spec of scenario.workflows ?? []) {
    const [first, ...rest] = spec.steps.map((name) => parts.get(name)!);
    const run = rest.reduce((chain: any, next) => chain.then(next), first);
    parts.set(
      spec.name,
      workflow({
        id: `${spec.name}${suffix}`,
        run,
        idempotency: idempotent(spec.name) ? duplicateIdempotency : undefined,
      }),
    );
  }

  // The versions hash the IDs, and the IDs contain the suffix.
  const versions = [...parts.values()].flatMap((part) =>
    part.kind === "workflow" ? [part.version] : [],
  );
  // Normalize after the first trigger returns the run ID.
  const captured: Captured[] = [];
  const sub = nc.subscribe(">", {
    callback: (_error, msg) => {
      if (msg.subject.includes(suffix)) captured.push(capture(msg));
    },
  });
  await nc.flush();

  const target = parts.get(scenario.target)!;
  const registrations: Registrable[] = [];
  for (const part of parts.values()) {
    if (part.kind === "task") registrations.push({ task: part, concurrency: 1 });
    else if (part === target) registrations.push({ workflow: part });
  }
  // The worker registers the workflow before the client can trigger it.
  const worker = await testWorker({ logger: quiet }, [
    { project, connection: { servers }, tasks: registrations },
  ]).start();

  const client = await createClient({ servers, project });
  const { runId } = await client.trigger(target as any, scenario.input);
  if (scenario.duplicate) await client.trigger(target as any, scenario.input);

  const lastStep = target.kind === "workflow" ? target.steps.length - 1 : 0;
  const deadline = Date.now() + 10_000;
  terminal: while (Date.now() < deadline) {
    for (let step = 0; step <= lastStep; step++) {
      const result = await readHistory(jsm, project, runId, step);
      if (!result) break;
      if (result.status === "failed" || step === lastStep) break terminal;
    }
    await Bun.sleep(50);
  }
  for (let before = -1; before !== captured.length;) {
    before = captured.length;
    await Bun.sleep(500);
  }

  sub.unsubscribe();
  await worker.stop();
  await client.close();
  const entries = captured.flatMap<Entry>((msg) => normalize(msg, suffix, versions, runId) ?? []);
  // Plain code unit order, like the byte order of `sort_by_key` in parity.rs.
  return entries.sort((a, b) => {
    const [x, y] = [sortKey(a), sortKey(b)];
    return x < y ? -1 : x > y ? 1 : 0;
  });
}

test("the TypeScript worker and client match the shared traces", async () => {
  const nc = await connect({ servers });
  const jsm = await jetstreamManager(nc);
  try {
    for (const scenario of scenarios as Scenario[]) {
      const expected = await Bun.file(
        `${import.meta.dir}/fixtures/parity/${scenario.name}.trace.json`,
      ).json();
      expect({ scenario: scenario.name, trace: await trace(scenario, nc, jsm) }).toEqual({
        scenario: scenario.name,
        trace: expected,
      });
    }
  } finally {
    await nc.drain();
  }
}, 60_000);
