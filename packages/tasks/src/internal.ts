import {
  JetStreamApiCodes,
  JetStreamApiError,
  RetentionPolicy,
  StorageType,
  type JetStreamClient,
  type JetStreamManager,
} from "@nats-io/jetstream";
import { headers as natsHeaders, nanos, type MsgHdrs } from "@nats-io/transport-node";
import { urlAlphabet } from "nanoid";
import { createHash } from "node:crypto";

export const TASKS_STREAM = "TRESLE_TASKS";
export const HISTORY_STREAM = "TRESLE_HISTORY";
export const RESULTS_STREAM = "TRESLE_RESULTS";
export const WORKFLOWS_STREAM = "TRESLE_WORKFLOWS";
export const ADVISORIES_STREAM = "TRESLE_ADVISORIES";
export const REAPER_CONSUMER = "reaper";

export const Header = {
  RunId: "Tresle-Run-Id",
  Step: "Tresle-Step",
  WorkflowId: "Tresle-Workflow",
  WorkflowStart: "Tresle-Workflow-Start",
  WorkflowVersion: "Tresle-Workflow-Version",
} as const;

export const subjects = {
  task: (taskId: string, version: number) => `tresle.task.${taskId}.${version}`,
  history: (runId: string, key: HistoryKey) => {
    assertValidRunId(runId);
    return `tresle.history.${runId}.${key}`;
  },
  result: (key: ResultKey) => {
    assertValidRunId(key.runId);
    assertValidExecutionId(key.executionId);
    return `tresle.result.${key.runId}.${key.executionId}`;
  },
  workflow: (workflowId: string, version: string) => {
    assertValidId("workflow id", workflowId);
    assertValidId("workflow version", version);
    return `tresle.workflow.${workflowId}.${version}`;
  },
  event: (runId: string, eventId: string) => {
    assertValidRunId(runId);
    return `tresle.history.${runId}.event.${eventId}`;
  },
  maxDeliveriesAdvisory: `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.${TASKS_STREAM}.*`,
};

/** A task step index. */
export type HistoryKey = number;

export interface ResultKey {
  runId: string;
  executionId: string;
}

export const consumerNames = {
  task: (taskId: string, version: number) => `task_${taskId}_v${version}`,
};

export const msgIds = {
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
    subjects: ["tresle.task.>"],
    retention: RetentionPolicy.Workqueue,
    storage: StorageType.File,
    duplicate_window: nanos(DAY_MS),
  },
  {
    name: HISTORY_STREAM,
    subjects: ["tresle.history.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
    max_age: nanos(7 * DAY_MS),
    duplicate_window: nanos(DAY_MS),
  },
  {
    name: RESULTS_STREAM,
    subjects: ["tresle.result.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
    max_age: nanos(8 * DAY_MS),
    duplicate_window: nanos(DAY_MS),
  },
  {
    name: WORKFLOWS_STREAM,
    subjects: ["tresle.workflow.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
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

export async function ensureStreams(
  jsm: JetStreamManager,
  mode: StreamMode = streamModeFromEnv(),
): Promise<void> {
  for (const cfg of DEFAULT_STREAMS) await ensureStream(jsm, cfg, mode);
}

async function ensureStream(
  jsm: JetStreamManager,
  cfg: StreamConfig,
  mode: StreamMode,
): Promise<void> {
  let existing: StreamConfig;
  try {
    existing = (await jsm.streams.info(cfg.name)).config;
  } catch (err) {
    if (!(err instanceof JetStreamApiError && err.code === JetStreamApiCodes.StreamNotFound))
      throw err;
    if (mode === "require") {
      throw new Error(
        `stream ${cfg.name} does not exist. Create it on the NATS server before you start tresle. ` +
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
      `stream ${cfg.name} is not compatible with tresle. ` +
        `Set retention to "${cfg.retention}" (now "${existing.retention}") ` +
        `and include the subjects ${JSON.stringify(cfg.subjects)}.`,
    );
  }
}

const ID_ALPHABET = new Set(urlAlphabet);
export const MAX_ID_BYTES = 128;

export function assertValidId(kind: string, value: string): void {
  if (value.length > MAX_ID_BYTES) {
    throw new Error(`invalid ${kind}: must not exceed ${MAX_ID_BYTES} bytes`);
  }
  if (value.length === 0 || ![...value].every((character) => ID_ALPHABET.has(character))) {
    throw new Error(`invalid ${kind}: use only letters, digits, "_" and "-"`);
  }
}

export function assertValidVersion(owner: string, version: number): void {
  if (!Number.isInteger(version) || version < 1 || version > 0xffff_ffff) {
    throw new Error(
      `${owner}: version must be an integer from 1 to ${0xffff_ffff}, got ${version}`,
    );
  }
}

export function assertValidRunId(runId: string): void {
  assertValidId("run id", runId);
}

export function assertValidExecutionId(executionId: string): void {
  assertValidId("execution id", executionId);
}

export interface TaskMessage {
  input: unknown;
}

export interface StepHeaders {
  runId: string;
  step: number;
  workflowId?: string;
  workflowStart?: string;
  workflowVersion?: string;
}

export interface RunTaskNode {
  nodeId: string;
  step: number;
  taskId: string;
  taskVersion: number;
  workflowVersion?: string;
  parentWorkflowId?: string;
  workflowPath?: string[];
  parentNodeId?: string;
}

interface EventBase {
  eventId: string;
  runId: string;
  at: string;
}

export type ExecutionEvent =
  | (EventBase & { type: "task_started"; node: RunTaskNode; attempt: number; input: unknown })
  | (EventBase & { type: "task_retrying"; node: RunTaskNode; attempt: number })
  | (EventBase & {
      type: "workflow_started";
      workflowId: string;
      workflowVersion: string;
      workflowPath: string[];
      parentNodeId?: string;
      input: unknown;
    })
  | (EventBase & { type: "workflow_completed"; workflowId: string })
  | (EventBase & { type: "workflow_failed"; workflowId: string; failedNodeId?: string });

export function makeHeaders(h: StepHeaders): MsgHdrs {
  assertValidRunId(h.runId);
  const hdrs = natsHeaders();
  hdrs.set(Header.RunId, h.runId);
  hdrs.set(Header.Step, String(h.step));
  if (h.workflowId) hdrs.set(Header.WorkflowId, h.workflowId);
  if (h.workflowStart) hdrs.set(Header.WorkflowStart, h.workflowStart);
  if (h.workflowVersion) hdrs.set(Header.WorkflowVersion, h.workflowVersion);
  return hdrs;
}

export function makeTriggerHeaders(
  runId: string,
  workflow?: { id: string; version: string },
): MsgHdrs {
  assertValidRunId(runId);
  const hdrs = natsHeaders();
  hdrs.set(Header.RunId, runId);
  if (workflow) {
    assertValidId("workflow id", workflow.id);
    assertValidId("workflow version", workflow.version);
    hdrs.set(Header.WorkflowStart, workflow.id);
    hdrs.set(Header.WorkflowVersion, workflow.version);
  }
  return hdrs;
}

export function readHeaders(hdrs: MsgHdrs | undefined): StepHeaders {
  const runId = hdrs?.get(Header.RunId);
  const step = Number(hdrs?.get(Header.Step) ?? "0");
  if (!runId || !Number.isInteger(step) || step < 0) {
    throw new Error(`message has no valid ${Header.RunId} or ${Header.Step} header`);
  }
  assertValidRunId(runId);
  const workflowId = readWorkflowId(hdrs?.get(Header.WorkflowId));
  const workflowStart = readWorkflowId(hdrs?.get(Header.WorkflowStart));
  if (workflowId && workflowStart) {
    throw new Error("ambiguous headers");
  }
  if (workflowId && step === 0) {
    throw new Error("a workflow continuation cannot use step zero");
  }
  const workflowVersion = hdrs?.get(Header.WorkflowVersion) || undefined;
  if (workflowId || workflowStart) {
    if (!workflowVersion) throw new Error("a workflow task has no version");
    assertValidId("workflow version", workflowVersion);
  }
  return { runId, step, workflowId, workflowStart, workflowVersion };
}

function readWorkflowId(value: string | undefined): string | undefined {
  if (!value) return undefined;
  assertValidId("workflow id", value);
  return value;
}

const encoder = new TextEncoder();

export function encodeJson(value: unknown): Uint8Array {
  // TODO Safety?
  return encoder.encode(JSON.stringify(value ?? null));
}

export type TaskResult =
  | {
      status: "completed";
      input?: unknown;
      output: unknown;
      attempt: number;
      at: string;
      node?: RunTaskNode;
    }
  | {
      status: "failed";
      input?: unknown;
      error: { name: string; message: string };
      attempt: number;
      at: string;
      node?: RunTaskNode;
    };

export type HistoryRecord = TaskResult;

export interface ResultReceipt {
  status: TaskResult["status"];
  attempt: number;
  at: string;
  node?: RunTaskNode;
}

export interface WorkflowStep {
  taskId: string;
  taskVersion: number;
  workflowPath: readonly string[];
}

export interface WorkflowDefinition {
  workflowId: string;
  version: string;
  steps: WorkflowStep[];
}

export const WORKFLOW_VERSION_LENGTH = 16;

/** The worker hashes the same bytes. Keep the key order of each step. */
export function workflowVersion(steps: readonly WorkflowStep[]): string {
  const canonical = JSON.stringify(
    steps.map(({ taskId, taskVersion, workflowPath }) => ({ taskId, taskVersion, workflowPath })),
  );
  return createHash("sha256").update(canonical).digest("hex").slice(0, WORKFLOW_VERSION_LENGTH);
}

export async function readWorkflowDefinition(
  jsm: JetStreamManager,
  workflowId: string,
  version: string,
): Promise<WorkflowDefinition | undefined> {
  const stored = await jsm.streams.getMessage(WORKFLOWS_STREAM, {
    last_by_subj: subjects.workflow(workflowId, version),
  });
  return stored ? stored.json<WorkflowDefinition>() : undefined;
}

export async function readReceipt(
  jsm: JetStreamManager,
  runId: string,
  key: HistoryKey,
): Promise<ResultReceipt | undefined> {
  const stored = await jsm.streams.getMessage(HISTORY_STREAM, {
    last_by_subj: subjects.history(runId, key),
  });
  return stored ? stored.json<ResultReceipt>() : undefined;
}

export async function readResult(
  jsm: JetStreamManager,
  key: ResultKey,
): Promise<TaskResult | undefined> {
  const stored = await jsm.streams.getMessage(RESULTS_STREAM, {
    last_by_subj: subjects.result(key),
  });
  return stored ? stored.json<TaskResult>() : undefined;
}

export async function readHistory(
  jsm: JetStreamManager,
  runId: string,
  key: HistoryKey,
): Promise<HistoryRecord | undefined> {
  return readResult(jsm, { runId, executionId: String(key) });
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
    await js.publish(subjects.result({ runId, executionId: String(key) }), encodeJson(record), {
      expect: { lastSubjectSequence: 0 },
    });
    return { written: true, record };
  } catch (err) {
    if (
      err instanceof JetStreamApiError &&
      err.code === JetStreamApiCodes.StreamWrongLastSequence
    ) {
      const existing = await readHistory(jsm, runId, key);
      if (existing) return { written: false, record: existing };
    }
    throw err;
  }
}

export async function writeReceiptOnce(
  js: JetStreamClient,
  jsm: JetStreamManager,
  runId: string,
  key: HistoryKey,
  receipt: ResultReceipt,
): Promise<{ written: boolean; receipt: ResultReceipt }> {
  try {
    await js.publish(subjects.history(runId, key), encodeJson(receipt), {
      expect: { lastSubjectSequence: 0 },
    });
    return { written: true, receipt };
  } catch (err) {
    if (
      err instanceof JetStreamApiError &&
      err.code === JetStreamApiCodes.StreamWrongLastSequence
    ) {
      const existing = await readReceipt(jsm, runId, key);
      if (existing) return { written: false, receipt: existing };
    }
    throw err;
  }
}

export async function appendExecutionEvent(
  js: JetStreamClient,
  event: ExecutionEvent,
): Promise<void> {
  try {
    await js.publish(subjects.event(event.runId, event.eventId), encodeJson(event), {
      expect: { lastSubjectSequence: 0 },
    });
  } catch (err) {
    if (
      err instanceof JetStreamApiError &&
      err.code === JetStreamApiCodes.StreamWrongLastSequence
    ) {
      return;
    }
    throw err;
  }
}

export { isNonRetryable } from "./errors.ts";
export { retryDelayMs, validateInput } from "./task.ts";
