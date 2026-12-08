import { NonRetryableError, task, workflow } from "@tresle/tasks";
import { z } from "zod";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const jitter = (min: number, max: number) => min + Math.floor(Math.random() * (max - min));

const stage = (id: string, ms: [number, number]) =>
  task({
    id,
    version: 1,
    input: z.any(),
    run: async (input: { stages?: string[] } | undefined) => {
      await sleep(jitter(...ms));
      return { ...input, stages: [...(input?.stages ?? []), id] };
    },
  });

/** Fails the first 2 attempts of each run. */
const attempts = new Map<string, number>();
export const flakyUpload = task({
  id: "flaky-upload",
  version: 1,
  input: z.any(),
  retry: { maxAttempts: 4, initialDelayMs: 1500, factor: 1 },
  run: async (input: { stages?: string[] } | undefined, ctx) => {
    await sleep(jitter(400, 900));
    const attempt = (attempts.get(ctx.runId) ?? 0) + 1;
    attempts.set(ctx.runId, attempt);
    if (attempt < 3) throw new Error(`upload timed out (attempt ${attempt})`);
    return { ...input, stages: [...(input?.stages ?? []), "flaky-upload"], uploaded: true };
  },
});

const ingest = ["fetch-source", "parse-rows", "validate-schema"].map((id) =>
  stage(id, [700, 1400]),
);
const transform = [
  "dedupe",
  "enrich-geo",
  "enrich-currency",
  "aggregate-daily",
  "aggregate-weekly",
  "render-charts",
].map((id) => stage(id, [500, 1200]));
const publish = stage("publish-report", [800, 1500]);

const chain = (parts: readonly any[]): any =>
  parts.slice(1).reduce((all, next) => all.then(next), parts[0]);

/** 3 ingest steps in a nested workflow, then 6 transform steps, a flaky upload, and a publish. */
export const ingestWorkflow = workflow({ id: "ingest", run: chain(ingest) });
export const reportPipeline = workflow({
  id: "report-pipeline",
  run: chain([ingestWorkflow, ...transform, flakyUpload, publish]),
});

export const fetchOrder = stage("fetch-order", [600, 1000]);
export const reserveStock = stage("reserve-stock", [1500, 2500]);
export const sendEmail = stage("send-email", [400, 800]);
export const fulfilOrder = workflow({
  id: "fulfil-order",
  run: chain([fetchOrder, reserveStock, sendEmail]),
  idempotency: { ttl: 30_000, key: (input) => input.orderId ?? "none" },
});

export const chargeCard = task({
  id: "charge-card",
  version: 3,
  input: z.object({ cents: z.number() }),
  retry: { maxAttempts: 1 },
  run: async ({ cents }) => {
    await sleep(jitter(300, 900));
    if (cents % 3 === 0) throw new NonRetryableError("card declined");
    return { charged: cents };
  },
});

/** No worker registers this task, so its runs stay queued. */
export const nightlyExport = stage("nightly-export", [500, 1000]);

export const reportTasks = [...ingest, ...transform, flakyUpload, publish];
export const shopTasks = [fetchOrder, reserveStock, sendEmail];
