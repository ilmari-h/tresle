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
    getHistory: async (runId, key) => readHistory(await manager(), runId, key),
    close: async () => {
      if (opts.ownsConnection) await nc.drain();
    },
  };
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

  const ack =
    target.kind === "task"
      ? await js.publish(subjects.task(target.id), encodeJson({ input }), {
          msgID: msgIds.step(runId, 0),
          headers: makeHeaders({
            runId,
            step: 0,
            node: { nodeId: `${runId}:0`, step: 0, taskId: target.id },
            next: [],
          }),
        })
      : await js.publish(subjects.workflow(target.id), encodeJson({ input }), {
          msgID: msgIds.workflow(runId),
          headers: makeHeaders({ runId, step: 0, workflowId: target.id, next: [] }),
        });
  return { runId, enqueued: !ack.duplicate };
}
