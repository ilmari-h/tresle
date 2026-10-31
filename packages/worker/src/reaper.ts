import type { JsMsg } from "@nats-io/jetstream";
import { consumerNames, readHeaders, TASKS_STREAM, writeHistoryOnce } from "@trestle/tasks/internal";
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
    const stored = await env.jsm.streams.getMessage(TASKS_STREAM, { seq: advisory.stream_seq });
    if (stored) {
      const h = readHeaders(stored.header);
      const key = advisory.consumer.startsWith(consumerNames.workflow("")) ? "workflow" : h.step;
      const { written } = await writeHistoryOnce(env.js, env.jsm, h.runId, key, {
        status: "failed",
        error: {
          name: "MaxDeliveriesExceeded",
          message: `no result after ${advisory.deliveries} deliveries`,
        },
        attempt: advisory.deliveries,
        at: new Date().toISOString(),
      });
      if (written) {
        env.logger.error(`reaper: ${stored.subject} ${h.runId}#${key} failed after ${advisory.deliveries} deliveries`);
      }
      await env.jsm.streams.deleteMessage(TASKS_STREAM, advisory.stream_seq, false);
    }
    await msg.ackAck();
  } catch (err) {
    env.logger.error("reaper: could not handle advisory, retrying:", err);
    msg.nak(RETRY_DELAY_MS);
  }
}
