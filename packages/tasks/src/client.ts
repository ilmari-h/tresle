import {
  jetstream,
  jetstreamManager,
  type JetStreamClient,
  type JetStreamManager,
} from "@nats-io/jetstream";
import { connect, type NatsConnection, type NodeConnectionOptions } from "@nats-io/transport-node";
import { nanoid } from "nanoid";
import {
  assertValidProjectId,
  assertValidRunId,
  assertValidVersion,
  ensureStreams,
  IDEMPOTENCY_STREAM,
  makeTriggerHeaders,
  msgIds,
  readHistory,
  readWorkflowDefinition,
  subjects,
  type HistoryKey,
  type HistoryRecord,
  type WorkflowDefinition,
  type WorkflowStep,
} from "./internal.ts";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { AnyTask, Idempotency } from "./task.ts";
import { assertValidId, idempotencyKey, validateInput } from "./task.ts";
import { createApiClient, type ApiConnection } from "./api.ts";
import type { AnyWorkflow } from "./workflow.ts";

export type Triggerable = AnyTask | AnyWorkflow;

export type TriggerInput<T extends Triggerable> = StandardSchemaV1.InferInput<T["input"]>;

export interface TriggerResult {
  runId: string;
  /** False when the idempotency key or the server matched an earlier trigger. */
  enqueued: boolean;
}

export type NatsClientConfig = NodeConnectionOptions & { project: string; api?: never };

export type ApiClientConfig = { api: ApiConnection } & {
  [K in Exclude<keyof NatsClientConfig, "api">]?: never;
};

export type ClientConfig = NatsClientConfig | ApiClientConfig;

export interface Client {
  /** In API mode, the `project` claim of the token. */
  readonly project: string;
  trigger<T extends Triggerable>(target: T, input: TriggerInput<T>): Promise<TriggerResult>;
  /** Triggers a task by ID and version without local schema validation or idempotency. */
  triggerTask(id: string, version: number, input: unknown): Promise<TriggerResult>;
  /** Triggers a workflow by ID and version without local schema validation or idempotency. A worker must register this version. */
  triggerWorkflow(workflowId: string, version: string, input: unknown): Promise<TriggerResult>;
  getHistory(runId: string, key: HistoryKey): Promise<HistoryRecord | undefined>;
  /** Does nothing in API mode. */
  close(): Promise<void>;
}

export interface NatsClient extends Client {
  readonly connection: NatsConnection;
}

export async function createClient(config: NatsClientConfig): Promise<NatsClient>;
export async function createClient(config: ApiClientConfig): Promise<Client>;
export async function createClient(config: ClientConfig): Promise<Client>;
export async function createClient(config: ClientConfig): Promise<Client> {
  if (config.api) return createApiClient(config.api);
  const { project, api: _, ...connection } = config;
  assertValidProjectId(project);
  const nc = await connect(connection);
  try {
    await ensureStreams(await jetstreamManager(nc));
  } catch (err) {
    await nc.close();
    throw err;
  }
  return fromConnection(nc, { project, ownsConnection: true });
}

/** Wraps a connection the caller owns. `close()` does not close it. The streams must exist. */
export function fromConnection(
  nc: NatsConnection,
  opts: { project: string; ownsConnection?: boolean },
): NatsClient {
  const { project } = opts;
  assertValidProjectId(project);
  const js = jetstream(nc);
  let jsm: ReturnType<typeof jetstreamManager> | undefined;
  const manager = () => (jsm ??= jetstreamManager(nc));
  return {
    connection: nc,
    project,
    trigger: async (target, input) => trigger(js, await manager(), project, target, input),
    triggerTask: (id, version, input) => triggerTaskById(js, project, id, version, input),
    triggerWorkflow: async (workflowId, version, input) =>
      triggerWorkflowById(js, await manager(), project, workflowId, version, input),
    getHistory: async (runId, key) => readHistory(await manager(), project, runId, key),
    close: async () => {
      if (opts.ownsConnection) await nc.drain();
    },
  };
}

async function triggerWorkflowById(
  js: JetStreamClient,
  jsm: JetStreamManager,
  project: string,
  workflowId: string,
  version: string,
  input: unknown,
): Promise<TriggerResult> {
  assertTriggerId("workflow", workflowId);
  const first = (await registeredDefinition(jsm, project, workflowId, version)).steps[0];
  if (!first) throw new Error(`workflow "${workflowId}" has no steps`);
  return publishWorkflowStart(js, project, workflowId, version, first, input, {
    runId: nanoid(),
    newRun: true,
  });
}

async function registeredDefinition(
  jsm: JetStreamManager,
  project: string,
  workflowId: string,
  version: string,
): Promise<WorkflowDefinition> {
  const definition = await readWorkflowDefinition(jsm, project, workflowId, version);
  if (!definition) {
    throw new Error(
      `workflow "${workflowId}" version ${version} is not registered by any worker in project "${project}"`,
    );
  }
  return definition;
}

function assertTriggerId(kind: "task" | "workflow", id: string): void {
  assertValidId(`${kind} id`, id);
}

async function triggerTaskById(
  js: JetStreamClient,
  project: string,
  id: string,
  version: number,
  input: unknown,
): Promise<TriggerResult> {
  assertTriggerId("task", id);
  assertValidVersion(`task "${id}"`, version);
  return publishTask(js, project, id, version, input, { runId: nanoid(), newRun: true });
}

interface Claim {
  runId: string;
  /** False when an earlier trigger holds the idempotency key. */
  newRun: boolean;
}

async function claimRunId(
  js: JetStreamClient,
  jsm: JetStreamManager,
  project: string,
  targetId: string,
  idempotency: Idempotency<unknown> | undefined,
  input: unknown,
): Promise<Claim> {
  const candidate = nanoid();
  if (!idempotency) return { runId: candidate, newRun: true };
  const key = idempotencyKey(targetId, idempotency, input);
  const subject = subjects.idempotency(project, targetId, key);
  try {
    // Nats-TTL is in whole seconds and has no unit suffix.
    await js.publish(subject, candidate, {
      expect: { lastSubjectSequence: 0 },
      ttl: String(Math.max(1, Math.ceil(idempotency.ttl / 1000))),
    });
    return { runId: candidate, newRun: true };
  } catch (err) {
    const stored = await jsm.streams.getMessage(IDEMPOTENCY_STREAM, { last_by_subj: subject });
    if (!stored) throw err;
    const runId = stored.string();
    assertValidRunId(runId);
    return { runId, newRun: false };
  }
}

async function publishTask(
  js: JetStreamClient,
  project: string,
  id: string,
  version: number,
  input: unknown,
  { runId, newRun }: Claim,
): Promise<TriggerResult> {
  const ack = await js.publish(
    subjects.task(project, id, version),
    encodeJson(`task "${id}" input`, { input }),
    {
      msgID: msgIds.step(project, runId, 0),
      headers: makeTriggerHeaders(runId),
    },
  );
  return { runId, enqueued: newRun && !ack.duplicate };
}

async function trigger(
  js: JetStreamClient,
  jsm: JetStreamManager,
  project: string,
  target: Triggerable,
  input: unknown,
): Promise<TriggerResult> {
  const first = target.kind === "task" ? target : target.steps[0];
  if (!first) throw new Error(`workflow "${target.id}" has no steps`);
  await validateInput(first.id, first.input, input);

  if (target.kind === "task") {
    const claim = await claimRunId(js, jsm, project, target.id, target.idempotency, input);
    return publishTask(js, project, target.id, target.version, input, claim);
  }

  await registeredDefinition(jsm, project, target.id, target.version);
  const claim = await claimRunId(js, jsm, project, target.id, target.idempotency, input);
  return publishWorkflowStart(
    js,
    project,
    target.id,
    target.version,
    { taskId: first.id, taskVersion: first.version },
    input,
    claim,
  );
}

async function publishWorkflowStart(
  js: JetStreamClient,
  project: string,
  workflowId: string,
  version: string,
  first: Pick<WorkflowStep, "taskId" | "taskVersion">,
  input: unknown,
  { runId, newRun }: Claim,
): Promise<TriggerResult> {
  const ack = await js.publish(
    subjects.task(project, first.taskId, first.taskVersion),
    encodeJson(`workflow "${workflowId}" input`, { input }),
    {
      msgID: msgIds.step(project, runId, 0),
      headers: makeTriggerHeaders(runId, { id: workflowId, version }),
    },
  );
  return { runId, enqueued: newRun && !ack.duplicate };
}

const encoder = new TextEncoder();

/** Throws for a `BigInt`, a circular reference, or a `toJSON` that throws. */
function encodeJson(label: string, value: unknown): Uint8Array {
  let json: string;
  try {
    json = JSON.stringify(value ?? null);
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    throw new Error(`${label}: the value cannot be serialized to JSON: ${reason}`, {
      cause: error,
    });
  }
  return encoder.encode(json);
}
