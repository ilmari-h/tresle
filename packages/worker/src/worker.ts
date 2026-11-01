import {
  AckPolicy,
  type Consumer,
  type JsMsg,
} from "@nats-io/jetstream";
import {
  connect,
  nanos,
  type NatsConnection,
  type NodeConnectionOptions,
} from "@nats-io/transport-node";
import type { AnyTask, AnyWorkflow } from "@tresle/tasks";
import {
  ADVISORIES_STREAM,
  consumerNames,
  REAPER_CONSUMER,
  subjects,
  TASKS_STREAM,
} from "@tresle/tasks/internal";
import { sleep, toDelayFn, type PullBackoff } from "./backoff.ts";
import { executeTask, executeWorkflow, type Env } from "./execute.ts";
import { Heartbeats } from "./heartbeats.ts";
import { WorkerJetStream } from "./jetstream.ts";
import { consoleLogger, type Logger } from "./logger.ts";
import { reap } from "./reaper.ts";

export type Registrable = AnyTask | AnyWorkflow;

export interface RegisterOptions {
  /** How many tasks of the given types this worker can run concurrently **/
  concurrency?: number;
}

interface Registration {
  item: Registrable;
  concurrency: number;
}

const DEFAULT_CONCURRENCY = 10;

export interface WorkerConfig extends NodeConnectionOptions {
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
    private readonly registrations: readonly Registration[],
  ) {}

  withConfig(config: WorkerConfig): WorkerBuilder {
    return new WorkerBuilder({ ...this.config, ...config }, this.registrations);
  }

  /** Registering an item again replaces its concurrency. */
  register(
    items: readonly Registrable[],
    opts: RegisterOptions = {},
  ): WorkerBuilder {
    const { concurrency = DEFAULT_CONCURRENCY } = opts;
    if (!Number.isInteger(concurrency) || concurrency < 1) {
      throw new Error(
        `concurrency must be an integer >= 1, got ${concurrency}`,
      );
    }
    const byKey = new Map<string, Registration>();
    for (const reg of [
      ...this.registrations,
      ...items.map((item) => ({ item, concurrency })),
    ]) {
      const key = `${reg.item.kind}:${reg.item.id}`;
      const prev = byKey.get(key);
      if (prev && prev.item !== reg.item)
        throw new Error(
          `two different ${reg.item.kind}s use the id "${reg.item.id}"`,
        );
      byKey.set(key, reg);
    }
    return new WorkerBuilder(this.config, [...byKey.values()]);
  }

  async start(): Promise<RunningWorker> {
    if (this.registrations.length === 0)
      throw new Error("register at least one task or workflow before start()");
    const {
      ackWaitMs = 30_000,
      logger = consoleLogger,
      pullBackoff,
      ...rest
    } = this.config;
    const pullDelay = toDelayFn(pullBackoff);
    const nc = await connect(rest);
    try {
      return await run(nc, this.registrations, {
        ackWaitMs,
        logger,
        pullDelay,
        connectionOptions: rest,
      });
    } catch (err) {
      await nc.close();
      throw err;
    }
  }
}

export const worker = new WorkerBuilder({}, []);

async function run(
  nc: NatsConnection,
  registrations: readonly Registration[],
  opts: {
    ackWaitMs: number;
    logger: Logger;
    pullDelay: (failures: number) => number;
    connectionOptions: NodeConnectionOptions;
  },
): Promise<RunningWorker> {
  const jetstream = await WorkerJetStream.create(nc);
  await jetstream.ensureStreams();
  const heartbeats = await Heartbeats.create(opts.connectionOptions, opts.ackWaitMs);
  const stop = new AbortController();
  const env: Env = {
    jetstream,
    heartbeats,
    logger: opts.logger,
    ackWaitMs: opts.ackWaitMs,
    stopSignal: stop.signal,
  };

  const consumers: {
    stream: string;
    name: string;
    handle: (m: JsMsg) => Promise<void>;
    loops: number;
  }[] = [];

  // Setup reaper
  // Records failures after exchausted retries and deletes dead messages
  await jetstream.upsertConsumer(ADVISORIES_STREAM, {
    durable_name: REAPER_CONSUMER,
    ack_policy: AckPolicy.Explicit,
    ack_wait: nanos(opts.ackWaitMs),
    max_deliver: REAPER_MAX_DELIVER,
  });
  consumers.push({
    stream: ADVISORIES_STREAM,
    name: REAPER_CONSUMER,
    handle: (m) => reap(env, m),
    loops: 1,
  });

  // Setup worker to consume tasks
  for (const { item, concurrency } of registrations) {
    const { name, cfg, handle } =
      item.kind === "task"
        ? {
            name: consumerNames.task(item.id),
            cfg: {
              filter_subject: subjects.task(item.id),
              max_deliver: item.retry.maxAttempts,
            },
            handle: (m: JsMsg) => executeTask(env, item, m),
          }
        : {
            name: consumerNames.workflow(item.id),
            cfg: {
              filter_subject: subjects.workflow(item.id),
              max_deliver: WORKFLOW_MAX_DELIVER,
            },
            handle: (m: JsMsg) => executeWorkflow(env, item, m),
          };
    await jetstream.upsertConsumer(TASKS_STREAM, {
      durable_name: name,
      ack_policy: AckPolicy.Explicit,
      ack_wait: nanos(opts.ackWaitMs),
      ...cfg,
    });
    consumers.push({ stream: TASKS_STREAM, name, handle, loops: concurrency });
  }

  const loops: Promise<void>[] = [];
  for (const c of consumers) {
    const consumer = await jetstream.getConsumer(c.stream, c.name);
    for (let i = 0; i < c.loops; i++)
      loops.push(pullLoop(c.name, consumer, c.handle, opts.pullDelay, env));
  }
  const summary = registrations.map(
    ({ item, concurrency }) => `${item.kind}:${item.id} x${concurrency}`,
  );
  opts.logger.info(`tresle worker started: ${summary.join(", ")}`);

  let stopPromise: Promise<void> | undefined;
  return {
    connection: nc,
    stop: () =>
      (stopPromise ??= (async () => {
        stop.abort();
        await Promise.all(loops);
        await heartbeats.close();
        await nc.drain();
      })()),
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
      env.logger.warn(
        `pull from ${name} failed (${failures} in a row), retrying in ${delay}ms:`,
        err,
      );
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
