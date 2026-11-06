import { jetstream, jetstreamManager, type JetStreamClient } from "@nats-io/jetstream";
import {
  connect,
  nuid,
  type NatsConnection,
  type NodeConnectionOptions,
} from "@nats-io/transport-node";
import {
  assertValidRunId,
  encodeJson,
  ensureStreams,
  makeHeaders,
  msgIds,
  readHistory,
  subjects,
  type HistoryKey,
  type HistoryRecord,
} from "./internal.ts";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { AnyTask } from "./task.ts";
import { validateInput } from "./task.ts";
import type { AnyWorkflow } from "./workflow.ts";

export type Triggerable = AnyTask | AnyWorkflow;

export type TriggerInput<T extends Triggerable> = StandardSchemaV1.InferInput<T["input"]>;

export interface TriggerOptions {
  /** Default: a new NUID. Triggering the same run id again inside the duplicate window is a no-op. */
  runId?: string;
}

export interface TriggerResult {
  runId: string;
  /** False when the server dropped the message as a duplicate of an earlier trigger. */
  enqueued: boolean;
}

export type ClientConfig = NodeConnectionOptions;

export interface Client {
  readonly connection: NatsConnection;
  trigger<T extends Triggerable>(
    target: T,
    input: TriggerInput<T>,
    opts?: TriggerOptions,
  ): Promise<TriggerResult>;
  /** Triggers a task by ID without local schema validation. */
  triggerTask(id: string, input: unknown, opts?: TriggerOptions): Promise<TriggerResult>;
  /** Triggers a registered workflow by ID and first task ID without local schema validation. */
  triggerWorkflow(
    workflowId: string,
    firstTaskId: string,
    input: unknown,
    opts?: TriggerOptions,
  ): Promise<TriggerResult>;
  getHistory(runId: string, key: HistoryKey): Promise<HistoryRecord | undefined>;
  close(): Promise<void>;
}

export async function createClient(config: ClientConfig = {}): Promise<Client> {
  const nc = await connect(config);
  try {
    await ensureStreams(await jetstreamManager(nc));
  } catch (err) {
    await nc.close();
    throw err;
  }
  return fromConnection(nc, { ownsConnection: true });
}

/** Wraps a connection the caller owns. `close()` does not close it. The streams must exist. */
export function fromConnection(
  nc: NatsConnection,
  opts: { ownsConnection?: boolean } = {},
): Client {
  const js = jetstream(nc);
  let jsm: ReturnType<typeof jetstreamManager> | undefined;
  const manager = () => (jsm ??= jetstreamManager(nc));
  return {
    connection: nc,
    trigger: (target, input, triggerOpts) => trigger(js, target, input, triggerOpts),
    triggerTask: (id, input, triggerOpts) => triggerTaskById(js, id, input, triggerOpts),
    triggerWorkflow: (workflowId, firstTaskId, input, triggerOpts) =>
      triggerWorkflowById(js, workflowId, firstTaskId, input, triggerOpts),
    getHistory: async (runId, key) => readHistory(await manager(), runId, key),
    close: async () => {
      if (opts.ownsConnection) await nc.drain();
    },
  };
}

async function triggerWorkflowById(
  js: JetStreamClient,
  workflowId: string,
  firstTaskId: string,
  input: unknown,
  opts: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = opts.runId ?? nuid.next();
  assertValidRunId(runId);
  assertTriggerId("workflow", workflowId);
  assertTriggerId("task", firstTaskId);
  return publishWorkflowStart(js, workflowId, firstTaskId, input, runId);
}

function assertTriggerId(kind: "task" | "workflow", id: string): void {
  if (!/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(id)) {
    throw new Error(`invalid ${kind} id "${id}": use only letters, digits, "_" and "-"`);
  }
}

async function triggerTaskById(
  js: JetStreamClient,
  id: string,
  input: unknown,
  opts: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = opts.runId ?? nuid.next();
  assertValidRunId(runId);
  assertTriggerId("task", id);
  const ack = await js.publish(subjects.task(id), encodeJson({ input }), {
    msgID: msgIds.step(runId, 0),
    headers: makeHeaders({
      runId,
      // TODO: Doesn't the worker know this? do we need to pass this in
      step: 0,
      node: { nodeId: `${runId}:0`, step: 0, taskId: id },
      next: [],
    }),
  });
  return { runId, enqueued: !ack.duplicate };
}

async function trigger(
  js: JetStreamClient,
  target: Triggerable,
  input: unknown,
  opts: TriggerOptions = {},
): Promise<TriggerResult> {
  const runId = opts.runId ?? nuid.next();
  assertValidRunId(runId);
  const first = target.kind === "task" ? target : target.steps[0];
  if (!first) throw new Error(`workflow "${target.id}" has no steps`);
  await validateInput(first.id, first.input, input);

  if (target.kind === "task") {
    const ack = await js.publish(subjects.task(target.id), encodeJson({ input }), {
      msgID: msgIds.step(runId, 0),
      headers: makeHeaders({
        runId,
        step: 0,
        node: { nodeId: `${runId}:0`, step: 0, taskId: target.id },
        next: [],
      }),
    });
    return { runId, enqueued: !ack.duplicate };
  }

  return publishWorkflowStart(js, target.id, first.id, input, runId);
}

async function publishWorkflowStart(
  js: JetStreamClient,
  workflowId: string,
  firstTaskId: string,
  input: unknown,
  runId: string,
): Promise<TriggerResult> {
  const ack = await js.publish(subjects.task(firstTaskId), encodeJson({ input }), {
    msgID: msgIds.step(runId, 0),
    headers: makeHeaders({
      runId,
      step: 0,
      workflowId,
      workflowStart: true,
      node: { nodeId: `${runId}:0`, step: 0, taskId: firstTaskId },
      next: [],
    }),
  });
  return { runId, enqueued: !ack.duplicate };
}
