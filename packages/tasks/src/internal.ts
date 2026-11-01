import {
  JetStreamApiCodes,
  JetStreamApiError,
  RetentionPolicy,
  StorageType,
  type JetStreamClient,
  type JetStreamManager,
} from "@nats-io/jetstream";
import { headers as natsHeaders, nanos, type MsgHdrs } from "@nats-io/transport-node";

export const TASKS_STREAM = "TRESTLE_TASKS";
export const HISTORY_STREAM = "TRESTLE_HISTORY";
export const ADVISORIES_STREAM = "TRESTLE_ADVISORIES";
export const REAPER_CONSUMER = "reaper";

export const Header = {
  RunId: "Trestle-Run-Id",
  Step: "Trestle-Step",
  WorkflowId: "Trestle-Workflow",
  /** Comma-separated task ids of the steps after this one. */
  Next: "Trestle-Next",
} as const;

export const subjects = {
  task: (taskId: string) => `trestle.task.${taskId}`,
  workflow: (workflowId: string) => `trestle.workflow.${workflowId}`,
  history: (runId: string, key: HistoryKey) => `trestle.history.${runId}.${key}`,
  maxDeliveriesAdvisory: `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.${TASKS_STREAM}.*`,
};

/** A step index, or "workflow" for the start message of a workflow run. */
export type HistoryKey = number | "workflow";

export const consumerNames = {
  task: (taskId: string) => `task_${taskId}`,
  workflow: (workflowId: string) => `workflow_${workflowId}`,
};

// TODO: What happens when steps change order? We should do migrations and probably versioned workflows.
export const msgIds = {
  workflow: (runId: string) => `${runId}:workflow`,
  step: (runId: string, step: number) => `${runId}:${step}`,
};

type StreamConfig = Parameters<JetStreamManager["streams"]["add"]>[0] & { name: string };

const DAY_MS = 24 * 60 * 60 * 1000;

/**
 * The infra owner creates and tunes these streams (replicas, limits, max age).
 * Only `name`, `subjects` and `retention` are required. `ensureStreams` uses these values
 * only to create a missing stream in "create" mode.
 */
export const DEFAULT_STREAMS: readonly StreamConfig[] = [
  {
    name: TASKS_STREAM,
    subjects: ["trestle.task.>", "trestle.workflow.>"],
    retention: RetentionPolicy.Workqueue,
    storage: StorageType.File,
    duplicate_window: nanos(DAY_MS),
  },
  {
    name: HISTORY_STREAM,
    subjects: ["trestle.history.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
    max_age: nanos(7 * DAY_MS),
    duplicate_window: nanos(DAY_MS),
  },
  {
    name: ADVISORIES_STREAM,
    subjects: [subjects.maxDeliveriesAdvisory],
    retention: RetentionPolicy.Workqueue,
    storage: StorageType.File,
    max_age: nanos(7 * DAY_MS),
  },
];

/** "create": create a missing stream. "require": throw if a stream is missing. Neither mode changes a stream that exists. */
export type StreamMode = "create" | "require";

/** "create" only when NODE_ENV is "development" or "test". */
export function streamModeFromEnv(): StreamMode {
  const env = process.env.NODE_ENV;
  return env === "development" || env === "test" ? "create" : "require";
}

export async function ensureStreams(jsm: JetStreamManager, mode: StreamMode = streamModeFromEnv()): Promise<void> {
  for (const cfg of DEFAULT_STREAMS) await ensureStream(jsm, cfg, mode);
}

async function ensureStream(jsm: JetStreamManager, cfg: StreamConfig, mode: StreamMode): Promise<void> {
  let existing: StreamConfig;
  try {
    existing = (await jsm.streams.info(cfg.name)).config;
  } catch (err) {
    if (!(err instanceof JetStreamApiError && err.code === JetStreamApiCodes.StreamNotFound)) throw err;
    if (mode === "require") {
      throw new Error(
        `stream ${cfg.name} does not exist. Create it on the NATS server before you start trestle. ` +
          `To create it automatically in local development, set NODE_ENV=development.`,
      );
    }
    try {
      await jsm.streams.add(cfg);
    } catch (addErr) {
      // Another process created it between info and add.
      if (!(addErr instanceof JetStreamApiError && addErr.code === 10058)) throw addErr;
    }
    return;
  }
  const missing = (cfg.subjects ?? []).filter((s) => !existing.subjects?.includes(s));
  if (existing.retention !== cfg.retention || missing.length > 0) {
    throw new Error(
      `stream ${cfg.name} is not compatible with trestle. ` +
        `Set retention to "${cfg.retention}" (now "${existing.retention}") ` +
        `and include the subjects ${JSON.stringify(cfg.subjects)}.`,
    );
  }
}

const RUN_ID_PATTERN = /^[A-Za-z0-9_-]+$/;

export function assertValidRunId(runId: string): void {
  if (!RUN_ID_PATTERN.test(runId)) {
    throw new Error(`invalid run id "${runId}": use only letters, digits, "_" and "-"`);
  }
}

export interface TaskMessage {
  input: unknown;
}

export interface StepHeaders {
  runId: string;
  step: number;
  workflowId?: string;
  next: string[];
}

export function makeHeaders(h: StepHeaders): MsgHdrs {
  const hdrs = natsHeaders();
  hdrs.set(Header.RunId, h.runId);
  hdrs.set(Header.Step, String(h.step));
  if (h.workflowId) hdrs.set(Header.WorkflowId, h.workflowId);
  if (h.next.length > 0) hdrs.set(Header.Next, h.next.join(","));
  return hdrs;
}

export function readHeaders(hdrs: MsgHdrs | undefined): StepHeaders {
  const runId = hdrs?.get(Header.RunId);
  const step = Number(hdrs?.get(Header.Step) ?? "0");
  if (!runId || !Number.isInteger(step) || step < 0) {
    throw new Error(`message has no valid ${Header.RunId} or ${Header.Step} header`);
  }
  const workflowId = hdrs?.get(Header.WorkflowId) || undefined;
  const next = (hdrs?.get(Header.Next) ?? "").split(",").filter(Boolean);
  return { runId, step, workflowId, next };
}

const encoder = new TextEncoder();

export function encodeJson(value: unknown): Uint8Array {
  return encoder.encode(JSON.stringify(value ?? null));
}

export type HistoryRecord =
  | { status: "completed"; output: unknown; attempt: number; at: string }
  | { status: "failed"; error: { name: string; message: string }; attempt: number; at: string };

export async function readHistory(
  jsm: JetStreamManager,
  runId: string,
  key: HistoryKey,
): Promise<HistoryRecord | undefined> {
  const stored = await jsm.streams.getMessage(HISTORY_STREAM, {
    last_by_subj: subjects.history(runId, key),
  });
  return stored ? stored.json<HistoryRecord>() : undefined;
}

/**
 * Writes the record only if the key has no record yet.
 * Returns the record that is in the stream after the call: this one, or the one that won.
 */
export async function writeHistoryOnce(
  js: JetStreamClient,
  jsm: JetStreamManager,
  runId: string,
  key: HistoryKey,
  record: HistoryRecord,
): Promise<{ written: boolean; record: HistoryRecord }> {
  try {
    await js.publish(subjects.history(runId, key), encodeJson(record), {
      expect: { lastSubjectSequence: 0 },
    });
    return { written: true, record };
  } catch (err) {
    if (err instanceof JetStreamApiError && err.code === JetStreamApiCodes.StreamWrongLastSequence) {
      const existing = await readHistory(jsm, runId, key);
      if (existing) return { written: false, record: existing };
    }
    throw err;
  }
}

export { isNonRetryable } from "./errors.ts";
export { retryDelayMs, validateInput } from "./task.ts";
