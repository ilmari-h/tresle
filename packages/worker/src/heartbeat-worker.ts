import { connect, type NatsConnection, type NodeConnectionOptions } from "@nats-io/transport-node";

declare const self: Worker;

type Command =
  | { type: "init"; options: NodeConnectionOptions; intervalMs: number }
  | { type: "start"; id: number; reply: string; timeoutMs?: number }
  | { type: "stop"; id: number }
  | { type: "close" };

const progress = new TextEncoder().encode("+WPI");
interface LeaseTimers {
  heartbeat: Timer;
  deadline?: Timer;
}

const timers = new Map<number, LeaseTimers>();
let connection: NatsConnection;
let intervalMs = 0;

self.onmessage = async ({ data }: MessageEvent<Command>) => {
  try {
    if (data.type === "init") {
      intervalMs = data.intervalMs;
      connection = await connect(data.options);
      postMessage({ type: "ready" });
      return;
    }
    if (data.type === "start") {
      connection.publish(data.reply, progress);
      await connection.flush();
      const heartbeat = setInterval(() => connection.publish(data.reply, progress), intervalMs);
      const deadline =
        data.timeoutMs === undefined
          ? undefined
          : setTimeout(() => {
              clearInterval(heartbeat);
              timers.delete(data.id);
            }, data.timeoutMs);
      timers.set(data.id, { heartbeat, deadline });
      postMessage({ type: "started", id: data.id });
      return;
    }
    if (data.type === "stop") {
      const lease = timers.get(data.id);
      if (lease) {
        clearInterval(lease.heartbeat);
        clearTimeout(lease.deadline);
      }
      timers.delete(data.id);
      return;
    }
    for (const lease of timers.values()) {
      clearInterval(lease.heartbeat);
      clearTimeout(lease.deadline);
    }
    timers.clear();
    await connection.drain();
    postMessage({ type: "closed" });
  } catch (error) {
    postMessage({ type: "error", error: error instanceof Error ? error.message : String(error) });
  }
};
