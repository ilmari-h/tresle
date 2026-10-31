import {
  AckPolicy,
  JetStreamApiCodes,
  JetStreamApiError,
  jetstream,
  jetstreamManager,
  type Consumer,
  type ConsumerConfig,
  type JetStreamManager,
  type JsMsg,
} from "@nats-io/jetstream";
import { connect, nanos, type NatsConnection, type NodeConnectionOptions } from "@nats-io/transport-node";
import type { AnyTask, AnyWorkflow } from "@trestle/tasks";
import {
  ADVISORIES_STREAM,
  consumerNames,
  REAPER_CONSUMER,
  ensureStreams,
  subjects,
  TASKS_STREAM,
} from "@trestle/tasks/internal";
import { sleep, toDelayFn, type PullBackoff } from "./backoff.ts";
import { executeTask, executeWorkflow, type Env } from "./execute.ts";
import { consoleLogger, type Logger } from "./logger.ts";
import { reap } from "./reaper.ts";

export type Registrable = AnyTask | AnyWorkflow;

export interface WorkerConfig extends NodeConnectionOptions {
  /** Messages handled at the same time, per registered task or workflow. Default 10. */
  concurrency?: number;
  /** Lease length. The worker extends it with a heartbeat at a third of this value. Default 30000. */
  ackWaitMs?: number;
  logger?: Logger;
  /** Delay between pulls after a pull fails. Resets after a pull that works. Default exponential, 500ms to 30s. */
  pullBackoff?: PullBackoff;
}

export interface RunningWorker {
  readonly connection: NatsConnection;
  /** Stops pulling, waits for in-flight handlers, then drains the connection. */
  stop(): Promise<void>;
}

const PULL_EXPIRES_MS = 2000;
const WORKFLOW_MAX_DELIVER = 10;
const REAPER_MAX_DELIVER = 20;

export class WorkerBuilder {
  constructor(
    private readonly config: WorkerConfig,
    private readonly items: readonly Registrable[],
  ) {}

  withConfig(config: WorkerConfig): WorkerBuilder {
    return new WorkerBuilder({ ...this.config, ...config }, this.items);
  }

  register(items: readonly Registrable[]): WorkerBuilder {
    const all = [...this.items, ...items];
    const seen = new Map<string, Registrable>();
    for (const item of all) {
      const key = `${item.kind}:${item.id}`;
      const prev = seen.get(key);
      if (prev && prev !== item) throw new Error(`two different ${item.kind}s use the id "${item.id}"`);
      seen.set(key, item);
    }
    return new WorkerBuilder(this.config, [...seen.values()]);
  }

  async start(): Promise<RunningWorker> {
    if (this.items.length === 0) throw new Error("register at least one task or workflow before start()");
    const { concurrency = 10, ackWaitMs = 30_000, logger = consoleLogger, pullBackoff, ...rest } = this.config;
    const pullDelay = toDelayFn(pullBackoff);
    const nc = await connect(rest);
    try {
      return await run(nc, this.items, { concurrency, ackWaitMs, logger, pullDelay });
    } catch (err) {
      await nc.close();
      throw err;
    }
  }
}

export const worker = new WorkerBuilder({}, []);

async function run(
  nc: NatsConnection,
  items: readonly Registrable[],
  opts: {
    concurrency: number;
    ackWaitMs: number;
    logger: Logger;
    pullDelay: (failures: number) => number;
  },
): Promise<RunningWorker> {
  const jsm = await jetstreamManager(nc);
  await ensureStreams(jsm);
  const js = jetstream(nc);
  const stop = new AbortController();
  const env: Env = { js, jsm, logger: opts.logger, ackWaitMs: opts.ackWaitMs, stopSignal: stop.signal };

  const consumers: { stream: string; name: string; handle: (m: JsMsg) => Promise<void>; loops: number }[] = [];

  // Setup reaper
  // Records failures after exchausted retries and deletes dead messages
  await upsertConsumer(jsm, ADVISORIES_STREAM, {
    durable_name: REAPER_CONSUMER,
    ack_policy: AckPolicy.Explicit,
    ack_wait: nanos(opts.ackWaitMs),
    max_deliver: REAPER_MAX_DELIVER,
  });
  consumers.push({ stream: ADVISORIES_STREAM, name: REAPER_CONSUMER, handle: (m) => reap(env, m), loops: 1 });

  // Setup worker to consume tasks
  for (const item of items) {
    const { name, cfg, handle } =
      item.kind === "task"
        ? {
            name: consumerNames.task(item.id),
            cfg: { filter_subject: subjects.task(item.id), max_deliver: item.retry.maxAttempts },
            handle: (m: JsMsg) => executeTask(env, item, m),
          }
        : {
            name: consumerNames.workflow(item.id),
            cfg: { filter_subject: subjects.workflow(item.id), max_deliver: WORKFLOW_MAX_DELIVER },
            handle: (m: JsMsg) => executeWorkflow(env, item, m),
          };
    await upsertConsumer(jsm, TASKS_STREAM, {
      durable_name: name,
      ack_policy: AckPolicy.Explicit,
      ack_wait: nanos(opts.ackWaitMs),
      ...cfg,
    });
    consumers.push({ stream: TASKS_STREAM, name, handle, loops: opts.concurrency });
  }

  const loops: Promise<void>[] = [];
  for (const c of consumers) {
    const consumer = await js.consumers.get(c.stream, c.name);
    for (let i = 0; i < c.loops; i++) loops.push(pullLoop(c.name, consumer, c.handle, opts.pullDelay, env));
  }
  opts.logger.info(`trestle worker started: ${items.map((i) => `${i.kind}:${i.id}`).join(", ")}`);

  return {
    connection: nc,
    stop: async () => {
      stop.abort();
      await Promise.all(loops);
      await nc.drain();
    },
  };
}

async function pullLoop(
  name: string,
  consumer: Consumer,
  handle: (m: JsMsg) => Promise<void>,
  pullDelay: (failures: number) => number,
  env: Env,
): Promise<void> {
  let failures = 0;
  while (!env.stopSignal.aborted) {
    let msg: JsMsg | null;
    try {
      msg = await consumer.next({ expires: PULL_EXPIRES_MS });
    } catch (err) {
      if (env.stopSignal.aborted) return;
      failures++;
      const delay = pullDelay(failures);
      env.logger.warn(`pull from ${name} failed (${failures} in a row), retrying in ${delay}ms:`, err);
      await sleep(delay, env.stopSignal);
      continue;
    }
    failures = 0;
    if (!msg) continue;
    try {
      await handle(msg);
    } catch (err) {
      // The lease expires and JetStream delivers the message again.
      env.logger.error(`handler for ${msg.subject} seq ${msg.seq} threw:`, err);
    }
  }
}

async function upsertConsumer(
  jsm: JetStreamManager,
  stream: string,
  cfg: Partial<ConsumerConfig> & { durable_name: string },
) {
  try {
    await jsm.consumers.info(stream, cfg.durable_name);
  } catch (err) {
    if (err instanceof JetStreamApiError && err.code === JetStreamApiCodes.ConsumerNotFound) {
      await jsm.consumers.add(stream, cfg);
      return;
    }
    throw err;
  }
  await jsm.consumers.update(stream, cfg.durable_name, cfg);
}
