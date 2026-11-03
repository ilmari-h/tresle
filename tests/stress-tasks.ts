import { NonRetryableError, task, workflow } from "@tresle/tasks";
import type { Logger } from "@tresle/worker";
import { z } from "zod";

export const newStats = (): Stats => ({
  executions: new Map(),
  startedBy: new Map(),
  inFlight: new Map(),
  maxInFlight: new Map(),
});

/** Deterministic 0..99 from a string, so a failed run can be replayed. */
export function roll(s: string): number {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return (h >>> 0) % 100;
}

export const quiet: Logger = { info() {}, warn() {}, error() {} };

export interface Stats {
  executions: Map<string, number>;
  /** `${runId}:${taskId}` to the names of the workers that started it. */
  startedBy: Map<string, Set<string>>;
  inFlight: Map<string, number>;
  maxInFlight: Map<string, number>;
}

export type StressComposition = "tasks" | "nested-workflows";

interface MakeTasksOptions {
  beforeRun?: (taskId: string, runId: string) => void;
  composition?: StressComposition;
}

/**
 * Each worker gets its own task objects with the same ids, so the test can see
 * which worker ran what and check each worker's concurrency limit.
 */
export function makeTasks(
  prefix: string,
  workerName: string,
  stats: Stats,
  options: MakeTasksOptions = {},
) {
  const { beforeRun, composition = "tasks" } = options;
  const track = async <T>(taskId: string, runId: string, fn: () => Promise<T>): Promise<T> => {
    beforeRun?.(taskId, runId);
    const key = `${workerName}:${taskId}`;
    const now = (stats.inFlight.get(key) ?? 0) + 1;
    stats.inFlight.set(key, now);
    stats.maxInFlight.set(key, Math.max(stats.maxInFlight.get(key) ?? 0, now));
    const run = `${runId}:${taskId}`;
    stats.executions.set(run, (stats.executions.get(run) ?? 0) + 1);
    stats.startedBy.set(run, (stats.startedBy.get(run) ?? new Set()).add(workerName));
    try {
      return await fn();
    } finally {
      stats.inFlight.set(key, stats.inFlight.get(key)! - 1);
    }
  };

  const add = task({
    id: `${prefix}-add`,
    input: z.object({ a: z.number(), b: z.number() }),
    retry: { maxAttempts: 6, initialDelayMs: 20, maxDelayMs: 200 },
    run: (input, ctx) =>
      track(`${prefix}-add`, ctx.runId, async () => {
        await Bun.sleep(roll(ctx.runId + "add") % 60);
        if (ctx.attempt === 1 && roll(ctx.runId + "flaky-add") < 30) throw new Error("flaky add");
        return { sum: input.a + input.b };
      }),
  });

  const double = task({
    id: `${prefix}-double`,
    input: z.object({ sum: z.number() }),
    retry: { maxAttempts: 6, initialDelayMs: 20, maxDelayMs: 200 },
    run: (input, ctx) =>
      track(`${prefix}-double`, ctx.runId, async () => {
        await Bun.sleep(roll(ctx.runId + "double") % 80);
        if (roll(ctx.runId + "poison") < 10) throw new NonRetryableError("poison");
        if (ctx.attempt <= 2 && roll(ctx.runId + "flaky-double") < 20)
          throw new Error("flaky double");
        return { doubled: input.sum * 2 };
      }),
  });

  const finish = task({
    id: `${prefix}-finish`,
    input: z.object({ doubled: z.number() }),
    retry: { maxAttempts: 6, initialDelayMs: 20, maxDelayMs: 200 },
    run: (input, ctx) =>
      track(`${prefix}-finish`, ctx.runId, async () => {
        await Bun.sleep(roll(ctx.runId + "finish") % 40);
        return { result: input.doubled + 1 };
      }),
  });

  const wf =
    composition === "tasks"
      ? workflow({ id: `${prefix}-wf`, run: add.then(double).then(finish) })
      : (() => {
          const addWorkflow = workflow({ id: `${prefix}-nested-add`, run: add });
          const mathWorkflow = workflow({
            id: `${prefix}-nested-math`,
            run: addWorkflow.then(double),
          });
          const wrappedMathWorkflow = workflow({
            id: `${prefix}-nested-wrapped-math`,
            run: mathWorkflow,
          });
          const finishWorkflow = workflow({ id: `${prefix}-nested-finish`, run: finish });
          const pipelineWorkflow = workflow({
            id: `${prefix}-nested-pipeline`,
            run: wrappedMathWorkflow.then(finishWorkflow),
          });
          return workflow({ id: `${prefix}-wf`, run: pipelineWorkflow });
        })();
  return { add, double, finish, wf };
}

export type Tasks = ReturnType<typeof makeTasks>;
