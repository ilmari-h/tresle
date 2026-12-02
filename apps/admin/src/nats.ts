import {
  DeliverPolicy,
  jetstream,
  jetstreamManager,
  type JetStreamClient,
  type JetStreamManager,
} from "@nats-io/jetstream";
import { connect, type NodeConnectionOptions } from "@nats-io/transport-node";
import { HISTORY_STREAM, type ExecutionEvent, type ResultReceipt } from "@tresle/tasks/internal";

/** Fetch wait for one read. A read asks only for messages that the stream already has. */
const FETCH_EXPIRES_MS = 1_000;

export interface JetStream {
  client: JetStreamClient;
  manager: JetStreamManager;
}

/**
 * One message from the history stream.
 * `value` is an event (task started, task retrying, workflow started, completed, failed),
 * or a terminal result receipt, which has no `type` field.
 */
export interface HistoryMessage {
  projectId: string;
  runId: string;
  executionId?: string;
  value: ExecutionEvent | ResultReceipt;
}

/** Connects to NATS and returns the JetStream client and manager. */
export async function connectJetStream(options: NodeConnectionOptions): Promise<JetStream> {
  const connection = await connect(options);
  return { client: jetstream(connection), manager: await jetstreamManager(connection) };
}

/**
 * Reads `count` messages from the history stream, oldest first, and stops.
 * `filter` limits the read to one subject pattern. Without it, the read covers the full stream.
 */
export async function* readHistory(
  client: JetStreamClient,
  count: number,
  filter?: string,
): AsyncGenerator<HistoryMessage> {
  if (count <= 0) return;
  const consumer = await client.consumers.get(HISTORY_STREAM, {
    deliver_policy: DeliverPolicy.All,
    ...(filter && { filter_subjects: filter }),
  });
  try {
    const messages = await consumer.fetch({ max_messages: count, expires: FETCH_EXPIRES_MS });
    for await (const message of messages) {
      // Subject: tresle.history.<projectId>.<runId>.<rest>
      const [, , projectId, runId, key] = message.subject.split(".");
      if (projectId && runId) {
        yield {
          projectId,
          runId,
          ...(key !== "event" && { executionId: key }),
          value: message.json(),
        };
      }
    }
  } finally {
    await consumer.delete();
  }
}
