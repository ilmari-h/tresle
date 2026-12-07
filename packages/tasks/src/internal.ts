import {
  JetStreamApiCodes,
  JetStreamApiError,
  RetentionPolicy,
  StorageType,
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
export const IDEMPOTENCY_STREAM = "TRESLE_IDEMPOTENCY";

export const Header = {
  RunId: "Tresle-Run-Id",
  Step: "Tresle-Step",
  WorkflowId: "Tresle-Workflow",
  WorkflowStart: "Tresle-Workflow-Start",
  WorkflowVersion: "Tresle-Workflow-Version",
} as const;

export const subjects = {
  task: (project: string, taskId: string, version: number) => {
    assertValidProjectId(project);
    return `tresle.task.${project}.${taskId}.${version}`;
  },
  history: (project: string, runId: string, key: HistoryKey) => {
    assertValidProjectId(project);
    assertValidRunId(runId);
    return `tresle.history.${project}.${runId}.${key}`;
  },
  result: (key: ResultKey) => {
    assertValidProjectId(key.projectId);
    assertValidRunId(key.runId);
    assertValidExecutionId(key.executionId);
    return `tresle.result.${key.projectId}.${key.runId}.${key.executionId}`;
  },
  workflow: (project: string, workflowId: string, version: string) => {
    assertValidProjectId(project);
    assertValidId("workflow id", workflowId);
    assertValidId("workflow version", version);
    return `tresle.workflow.${project}.${workflowId}.${version}`;
  },
  event: (project: string, runId: string, eventId: string) => {
    assertValidProjectId(project);
    assertValidRunId(runId);
    return `tresle.history.${project}.${runId}.event.${eventId}`;
  },
  /** The hash is the first 32 hex characters of the SHA-256 of the UTF-8 key. */
  idempotency: (project: string, targetId: string, key: string) => {
    assertValidProjectId(project);
    assertValidId("idempotency target id", targetId);
    const hash = createHash("sha256").update(key).digest("hex").slice(0, 32);
    return `tresle.idempotency.${project}.${targetId}.${hash}`;
  },
  maxDeliveriesAdvisory: `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.${TASKS_STREAM}.*`,
};

export const consumers = {
  task: (project: string, taskId: string, version: number) =>
    `${project}_task_${taskId}_v${version}`,
};

/** A task step index. */
export type HistoryKey = number;

export interface ResultKey {
  projectId: string;
  runId: string;
  executionId: string;
}

export const msgIds = {
  step: (project: string, runId: string, step: number) => `${project}:${runId}:${step}`,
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
  {
    name: IDEMPOTENCY_STREAM,
    subjects: ["tresle.idempotency.>"],
    retention: RetentionPolicy.Limits,
    storage: StorageType.File,
    max_msgs_per_subject: 1,
    allow_msg_ttl: true,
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
  if (cfg.allow_msg_ttl && !existing.allow_msg_ttl) {
    throw new Error(`stream ${cfg.name} is not compatible with tresle. Set allow_msg_ttl to true.`);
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

export const MAX_PROJECT_ID_BYTES = 64;
const PROJECT_ID = /^[A-Za-z0-9-]+$/;

export function assertValidProjectId(value: string): void {
  if (value.length > MAX_PROJECT_ID_BYTES) {
    throw new Error(`invalid project id: must not exceed ${MAX_PROJECT_ID_BYTES} bytes`);
  }
  if (!PROJECT_ID.test(value)) {
    throw new Error(`invalid project id: use only letters, digits and "-"`);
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
  project: string,
  workflowId: string,
  version: string,
): Promise<WorkflowDefinition | undefined> {
  const stored = await jsm.streams.getMessage(WORKFLOWS_STREAM, {
    last_by_subj: subjects.workflow(project, workflowId, version),
  });
  return stored ? stored.json<WorkflowDefinition>() : undefined;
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
  project: string,
  runId: string,
  key: HistoryKey,
): Promise<HistoryRecord | undefined> {
  return readResult(jsm, { projectId: project, runId, executionId: String(key) });
}

export { isNonRetryable } from "./errors.ts";
export { validateInput } from "./task.ts";
