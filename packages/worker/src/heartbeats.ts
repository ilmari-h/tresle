import type { JsMsg } from "@nats-io/jetstream";
import type { NodeConnectionOptions } from "@nats-io/transport-node";

interface Response {
  type: "ready" | "started" | "closed" | "error";
  id?: number;
  error?: string;
}

export class Heartbeats {
  private readonly worker: Worker;
  private readonly waits = new Map<
    string,
    { resolve: () => void; reject: (error: Error) => void }
  >();
  private nextId = 1;

  private constructor(worker: Worker) {
    this.worker = worker;
    worker.onerror = (event) => {
      const error = new Error(`heartbeat worker: ${event.message}`);
      for (const wait of this.waits.values()) wait.reject(error);
      this.waits.clear();
    };
    worker.onmessage = ({ data }: MessageEvent<Response>) => {
      if (data.type === "error") {
        const error = new Error(`heartbeat worker: ${data.error}`);
        for (const wait of this.waits.values()) wait.reject(error);
        this.waits.clear();
        return;
      }
      const key = data.type === "started" ? `started:${data.id}` : data.type;
      const wait = this.waits.get(key);
      if (!wait) return;
      this.waits.delete(key);
      wait.resolve();
    };
  }

  static async create(options: NodeConnectionOptions, ackWaitMs: number): Promise<Heartbeats> {
    structuredClone(options);
    const heartbeats = new Heartbeats(
      new Worker(new URL("./heartbeat-worker.ts", import.meta.url).href),
    );
    const ready = heartbeats.wait("ready");
    heartbeats.worker.postMessage({
      type: "init",
      options,
      intervalMs: Math.max(1, Math.floor(ackWaitMs / 3)),
    });
    await ready;
    return heartbeats;
  }

  async start(msg: JsMsg, timeoutMs?: number): Promise<number> {
    const reply = (msg as JsMsg & { reply: string }).reply;
    if (!reply) throw new Error("JetStream message has no acknowledgment subject");
    const id = this.nextId++;
    const started = this.wait(`started:${id}`);
    this.worker.postMessage({ type: "start", id, reply, timeoutMs });
    await started;
    return id;
  }

  stop(id: number): void {
    this.worker.postMessage({ type: "stop", id });
  }

  async close(): Promise<void> {
    const closed = this.wait("closed");
    this.worker.postMessage({ type: "close" });
    await closed;
    this.worker.terminate();
  }

  private wait(key: string): Promise<void> {
    return new Promise((resolve, reject) => this.waits.set(key, { resolve, reject }));
  }
}
