import type { JsMsg } from "@nats-io/jetstream";
import { consumerNames, readHeaders } from "@tresle/tasks/internal";
import type { Env } from "./execute.ts";

interface MaxDeliveriesAdvisory {
  stream: string;
  consumer: string;
  stream_seq: number;
  deliveries: number;
}

const RETRY_DELAY_MS = 5000;

/**
 * Handles one stored MAX_DELIVERIES advisory: records "failed" for a message that hit max_deliver
 * without a handler that recorded it (for example a crash on each attempt), then deletes it
 * from the work queue.
 */
export async function reap(env: Env, msg: JsMsg): Promise<void> {
  try {
    const advisory = msg.json<MaxDeliveriesAdvisory>();
    const stored = await env.jetstream.getTaskMessage(advisory.stream_seq);
    if (stored) {
      const h = readHeaders(stored.header);
      const key = advisory.consumer.startsWith(consumerNames.workflow(""))
        ? "workflow"
        : h.step;
      const { written } = await env.jetstream.writeHistoryOnce(h.runId, key, {
        status: "failed",
        error: {
          name: "MaxDeliveriesExceeded",
          message: `no result after ${advisory.deliveries} deliveries`,
        },
        attempt: advisory.deliveries,
        at: new Date().toISOString(),
        node: h.node,
      });
      if (written) {
        env.logger.error(
          `reaper: ${stored.subject} ${h.runId}#${key} failed after ${advisory.deliveries} deliveries`,
        );
      }
      if (h.workflowId) {
        await env.jetstream.appendExecutionEvent({
          eventId: `${h.runId}:${h.workflowId}:workflow_failed`,
          type: "workflow_failed",
          runId: h.runId,
          workflowId: h.workflowId,
          failedNodeId: h.node?.nodeId,
          at: new Date().toISOString(),
        });
      }
      await env.jetstream.deleteTaskMessage(advisory.stream_seq);
    }
    await msg.ackAck();
  } catch (err) {
    env.logger.error("reaper: could not handle advisory, retrying:", err);
    msg.nak(RETRY_DELAY_MS);
  }
}
