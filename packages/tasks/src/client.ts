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
import type { AnyTask } from "./task.ts";
import { assertValidId, validateInput } from "./task.ts";
import type { AnyWorkflow } from "./workflow.ts";

export type Triggerable = AnyTask | AnyWorkflow;

export type TriggerInput<T extends Triggerable> = StandardSchemaV1.InferInput<T["input"]>;

export interface TriggerOptions {
  /** Default: a new Nano ID. Triggering the same run id again inside the duplicate window is a no-op. */
  runId?: string;
}

export interface TriggerResult {
  runId: string;
  /** False when the server dropped the message as a duplicate of an earlier trigger. */
  enqueued: boolean;
}

export type ClientConfig = NodeConnectionOptions & { project: string };

export interface Client {
  readonly connection: NatsConnection;
  readonly project: string;
  trigger<T extends Triggerable>(
    target: T,
    input: TriggerInput<T>,
    opts?: TriggerOptions,
  ): Promise<TriggerResult>;
  /** Triggers a task by ID and version without local schema validation. */
  triggerTask(
    id: string,
    version: number,
    input: unknown,
    opts?: TriggerOptions,
  ): Promise<TriggerResult>;
  /** Triggers a workflow by ID and version without local schema validation. A worker must register this version. */
  triggerWorkflow(
    workflowId: string,
    version: string,
    input: unknown,
    opts?: TriggerOptions,
  ): Promise<TriggerResult>;
  getHistory(runId: string, key: HistoryKey): Promise<HistoryRecord | undefined>;
  close(): Promise<void>;
}

export async function createClient(config: ClientConfig): Promise<Client> {
  const { project, ...connection } = config;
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
): Client {
  const { project } = opts;
  assertValidProjectId(project);
  const js = jetstream(nc);
  let jsm: ReturnType<typeof jetstreamManager> | undefined;
  const manager = () => (jsm ??= jetstreamManager(nc));
  return {
    connection: nc,
    project,
    trigger: async (target, input, triggerOpts) =>
      trigger(js, await manager(), project, target, input, triggerOpts),
    triggerTask: (id, version, input, triggerOpts) =>
      triggerTaskById(js, project, id, version, input, triggerOpts),
    triggerWorkflow: async (workflowId, version, input, triggerOpts) =>
      triggerWorkflowById(js, await manager(), project, workflowId, version, input, triggerOpts),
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
  opts: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = opts.runId ?? nanoid();
  assertValidRunId(runId);
  assertTriggerId("workflow", workflowId);
  const first = (await registeredDefinition(jsm, project, workflowId, version)).steps[0];
  if (!first) throw new Error(`workflow "${workflowId}" has no steps`);
  return publishWorkflowStart(js, project, workflowId, version, first, input, runId);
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
  opts: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = opts.runId ?? nanoid();
  assertValidRunId(runId);
  assertTriggerId("task", id);
  assertValidVersion(`task "${id}"`, version);
  const ack = await js.publish(
    subjects.task(project, id, version),
    encodeJson(`task "${id}" input`, { input }),
    {
      msgID: msgIds.step(project, runId, 0),
      headers: makeTriggerHeaders(runId),
    },
  );
  return { runId, enqueued: !ack.duplicate };
}

async function trigger(
  js: JetStreamClient,
  jsm: JetStreamManager,
  project: string,
  target: Triggerable,
  input: unknown,
  opts: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = opts.runId ?? nanoid();
  assertValidRunId(runId);
  const first = target.kind === "task" ? target : target.steps[0];
  if (!first) throw new Error(`workflow "${target.id}" has no steps`);
  await validateInput(first.id, first.input, input);

  if (target.kind === "task") {
    const ack = await js.publish(
      subjects.task(project, target.id, target.version),
      encodeJson(`task "${target.id}" input`, { input }),
      {
        msgID: msgIds.step(project, runId, 0),
        headers: makeTriggerHeaders(runId),
      },
    );
    return { runId, enqueued: !ack.duplicate };
  }

  await registeredDefinition(jsm, project, target.id, target.version);
  return publishWorkflowStart(
    js,
    project,
    target.id,
    target.version,
    { taskId: first.id, taskVersion: first.version },
    input,
    runId,
  );
}

async function publishWorkflowStart(
  js: JetStreamClient,
  project: string,
  workflowId: string,
  version: string,
  first: Pick<WorkflowStep, "taskId" | "taskVersion">,
  input: unknown,
  runId: string,
): Promise<TriggerResult> {
  const ack = await js.publish(
    subjects.task(project, first.taskId, first.taskVersion),
    encodeJson(`workflow "${workflowId}" input`, { input }),
    {
      msgID: msgIds.step(project, runId, 0),
      headers: makeTriggerHeaders(runId, { id: workflowId, version }),
    },
  );
  return { runId, enqueued: !ack.duplicate };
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
