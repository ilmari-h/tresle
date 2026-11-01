import { afterAll, beforeAll, expect, test } from "bun:test";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";
import { connect, nuid, type NatsConnection } from "@nats-io/transport-node";
import { createClient, type Client } from "@tresle/tasks";
import {
  ADVISORIES_STREAM,
  consumerNames,
  HISTORY_STREAM,
  readHistory,
  REAPER_CONSUMER,
  TASKS_STREAM,
  type HistoryKey,
  type HistoryRecord,
} from "@tresle/tasks/internal";
import { worker, type RunningWorker } from "@tresle/worker";
import {
  makeTasks,
  newStats,
  quiet,
  roll,
  type Stats,
  type StressComposition,
  type Tasks,
} from "./stress-tasks.ts";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";

const RUNS = 150;
const DUPLICATE_EVERY = 5;
const CLIENTS = 3;
const ACK_WAIT_MS = 3000;
const CONCURRENCY = 4;
const SETTLE_TIMEOUT_MS = 90_000;
const ZOMBIES = 1;

let nc: NatsConnection;
let jsm: JetStreamManager;

beforeAll(async () => {
  nc = await connect({ servers });
  jsm = await jetstreamManager(nc);
});

afterAll(async () => {
  await nc.drain();
});


async function startWorker(
  name: string,
  pick: (t: Tasks) => Parameters<typeof worker.register>[0],
  prefix: string,
  stats: Stats,
  composition: StressComposition,
): Promise<RunningWorker> {
  const t = makeTasks(prefix, name, stats, { composition });
  return worker
    .withConfig({ servers, logger: quiet, ackWaitMs: ACK_WAIT_MS, name })
    .register(pick(t), { concurrency: CONCURRENCY })
    .start();
}

/** Closes the connection with no drain, so in-flight messages are neither acked nor naked. */
async function crash(w: RunningWorker): Promise<void> {
  await w.connection.close();
  await w.stop().catch(() => {});
}

async function historyCounts(runIds: Set<string>): Promise<Map<string, number>> {
  const info = await jsm.streams.info(HISTORY_STREAM, { subjects_filter: "tresle.history.>" });
  const counts = new Map<string, number>();
  for (const [subject, count] of Object.entries(info.state.subjects ?? {})) {
    const [, , runId, key] = subject.split(".");
    if (runId && key && runIds.has(runId)) counts.set(`${runId}.${key}`, count);
  }
  return counts;
}

/** Starts tests/stress-zombie.ts in its own process, because it blocks its event loop. */
function startZombie(prefix: string) {
  const proc = Bun.spawn(["bun", "run", `${import.meta.dir}/stress-zombie.ts`, prefix, servers, String(ACK_WAIT_MS), String(ZOMBIES)], {
    stdout: "pipe",
    stderr: "inherit",
  });
  const lines: string[] = [];
  let onReady: () => void = () => {};
  const ready = new Promise<void>((resolve) => (onReady = resolve));
  const done = (async () => {
    let buf = "";
    for await (const chunk of proc.stdout.pipeThrough(new TextDecoderStream())) {
      buf += chunk;
      const parts = buf.split("\n");
      buf = parts.pop()!;
      for (const line of parts) {
        lines.push(line);
        if (line === "ZOMBIE-READY") onReady();
      }
    }
    await proc.exited;
    onReady();
    return lines;
  })();
  return { ready, done };
}

type RunState = { terminal: false; reason: string } | { terminal: true; outcome: "completed" | "failed"; at: HistoryKey; record: HistoryRecord };

async function runState(runId: string): Promise<RunState> {
  const start = await readHistory(jsm, runId, "workflow");
  if (start) return { terminal: true, outcome: "failed", at: "workflow", record: start };
  for (const step of [0, 1, 2]) {
    const rec = await readHistory(jsm, runId, step);
    if (!rec) return { terminal: false, reason: `no record for step ${step}` };
    if (rec.status === "failed") return { terminal: true, outcome: "failed", at: step, record: rec };
    if (step === 2) return { terminal: true, outcome: "completed", at: step, record: rec };
  }
  throw new Error("unreachable");
}

async function runStress(composition: StressComposition): Promise<void> {
  const prefix = `st${nuid.next().slice(-6).toLowerCase()}`;
  const stats = newStats();
  const workers: RunningWorker[] = [];
  const clients: Client[] = [];

  try {
    // Mixed registrations: some workers can run only part of the chain.
    workers.push(await startWorker("w-all-1", (t) => [t.wf, t.add, t.double, t.finish], prefix, stats, composition));
    workers.push(await startWorker("w-all-2", (t) => [t.wf, t.add, t.double, t.finish], prefix, stats, composition));
    workers.push(await startWorker("w-front", (t) => [t.add, t.double], prefix, stats, composition));
    workers.push(await startWorker("w-back", (t) => [t.wf, t.finish], prefix, stats, composition));

    const zombie = startZombie(prefix);
    await zombie.ready;

    for (let i = 0; i < CLIENTS; i++) clients.push(await createClient({ servers }));
    const wf = makeTasks(prefix, "client", stats, { composition }).wf;

    const runIds = Array.from({ length: RUNS }, (_, i) => `${prefix}r${i}`);
    const inputs = new Map(runIds.map((id, i) => [id, { a: i, b: roll(id) }]));

    // All clients trigger at the same time. Every DUPLICATE_EVERY-th run is also sent by a second client.
    const triggers = runIds.flatMap((runId, i) => {
      const sends = [clients[i % CLIENTS]!];
      if (i % DUPLICATE_EVERY === 0) sends.push(clients[(i + 1) % CLIENTS]!);
      return sends.map((c) => c.trigger(wf, inputs.get(runId)!, { runId }).then((r) => ({ ...r, runId })));
    });

    // Crash two workers while runs are in flight, then add two late workers.
    const chaos = (async () => {
      await Bun.sleep(300);
      await crash(workers[0]!);
      await Bun.sleep(400);
      await crash(workers[2]!);
      await Bun.sleep(300);
      workers.push(
        await startWorker("w-late-1", (t) => [t.wf, t.add, t.double, t.finish], prefix, stats, composition),
      );
      workers.push(await startWorker("w-late-2", (t) => [t.double, t.finish], prefix, stats, composition));
    })();

    const results = await Promise.all(triggers);
    await chaos;

    // Duplicate triggers: exactly one enqueue for each run id.
    const enqueued = new Map<string, number>();
    for (const r of results) enqueued.set(r.runId, (enqueued.get(r.runId) ?? 0) + (r.enqueued ? 1 : 0));
    for (const runId of runIds) expect(enqueued.get(runId)).toBe(1);

    // Wait until every run is terminal.
    const deadline = Date.now() + SETTLE_TIMEOUT_MS;
    let states = new Map<string, RunState>();
    while (Date.now() < deadline) {
      states = new Map(await Promise.all(runIds.map(async (id) => [id, await runState(id)] as const)));
      if ([...states.values()].every((s) => s.terminal)) break;
      await Bun.sleep(250);
    }
    const stuck = [...states].filter(([, s]) => !s.terminal);
    expect(stuck.map(([id, s]) => `${id}: ${!s.terminal && s.reason}`)).toEqual([]);

    for (const runId of runIds) {
      const s = states.get(runId)!;
      if (!s.terminal) continue;
      const { a, b } = inputs.get(runId)!;
      if (roll(runId + "poison") < 10) {
        // A poisoned run fails at step 1 with the NonRetryableError, and step 2 never runs.
        expect({ runId, at: s.at, outcome: s.outcome, name: s.record.status === "failed" && s.record.error.name }).toEqual({
          runId,
          at: 1,
          outcome: "failed",
          name: "NonRetryableError",
        });
        expect(await readHistory(jsm, runId, 2)).toBeUndefined();
      } else {
        // Data flows through the chain to the correct run, with no mix of inputs between runs.
        expect({ runId, outcome: s.outcome, output: s.record.status === "completed" && s.record.output }).toEqual({
          runId,
          outcome: "completed",
          output: { result: (a + b) * 2 + 1 },
        });
      }
    }

    // The zombie lost each race: another worker recorded the step first, and the zombie discarded its late result.
    const zombieOut = await zombie.done;
    const started = zombieOut.filter((l) => l.startsWith("ZOMBIE-START")).length;
    const discarded = zombieOut.filter((l) => l.includes("discarding this result")).length;
    expect({ last: zombieOut.at(-1), started, discarded }).toEqual({ last: "ZOMBIE-DONE", started: ZOMBIES, discarded: ZOMBIES });

    // First record wins: no history subject has more than one record.
    const counts = await historyCounts(new Set(runIds));
    expect([...counts].filter(([, n]) => n !== 1)).toEqual([]);

    // Every task ran at least once for each run that reached it.
    for (const runId of runIds) expect(stats.executions.get(`${runId}:${prefix}-add`) ?? 0).toBeGreaterThanOrEqual(1);

    // No worker went over its limit for one task.
    expect([...stats.maxInFlight].filter(([, n]) => n > CONCURRENCY)).toEqual([]);

    // Nothing is left in the queues.
    for (const name of [
      consumerNames.workflow(`${prefix}-wf`),
      consumerNames.task(`${prefix}-add`),
      consumerNames.task(`${prefix}-double`),
      consumerNames.task(`${prefix}-finish`),
    ]) {
      const info = await jsm.consumers.info(TASKS_STREAM, name);
      expect({ name, pending: info.num_pending, inFlight: info.num_ack_pending }).toEqual({ name, pending: 0, inFlight: 0 });
    }
    const reaper = await jsm.consumers.info(ADVISORIES_STREAM, REAPER_CONSUMER);
    expect(reaper.num_pending + reaper.num_ack_pending).toBe(0);

    // The crashes hit runs in flight: another worker took over a task that a crashed worker started.
    const crashed = new Set(["w-all-1", "w-front"]);
    const takenOver = [...stats.startedBy.values()].filter(
      (names) => [...names].some((n) => crashed.has(n)) && [...names].some((n) => !crashed.has(n)),
    ).length;
    expect(takenOver).toBeGreaterThan(0);

    const extra = [...stats.executions].filter(([, n]) => n > 1).length;
    console.log(
      `stress (${composition}): ${RUNS} runs, ${takenOver} tasks taken over after a crash, ${ZOMBIES} late writes rejected, ${extra} tasks run more than once`,
    );
  } finally {
    await Promise.all(workers.map((w) => w.stop().catch(() => {})));
    await Promise.all(clients.map((c) => c.close()));
  }
}

test(
  "task-chain stress: each run ends once, with the correct result",
  () => runStress("tasks"),
  SETTLE_TIMEOUT_MS + 30_000,
);

test(
  "nested-workflow stress: each run ends once, with the correct result",
  () => runStress("nested-workflows"),
  SETTLE_TIMEOUT_MS + 30_000,
);
