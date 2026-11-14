import type { AnyTask, AnyWorkflow, ResultKey, TaskContext, TaskResult } from "@tresle/tasks";
import { isNonRetryable, validateInput } from "@tresle/tasks/internal";
import { createRequire } from "node:module";
import { consoleLogger, prefixed, type Logger } from "./logger.ts";

export type Registrable =
  | {
      readonly task: AnyTask;
      readonly workflow?: never;
      /** Maximum parallel runs for this task. Default 10. */
      readonly concurrency?: number;
    }
  | {
      readonly workflow: AnyWorkflow;
      readonly task?: never;
      readonly concurrency?: never;
    };

export type AuthConfig =
  | { type: "token"; token: string }
  | { type: "userpass"; username: string; password: string }
  | { type: "credentials"; path: string };

export interface TlsConfig {
  caFile?: string;
  certFile?: string;
  keyFile?: string;
}

export interface ExponentialBackoff {
  /** Default 500. */
  initialMs?: number;
  /** Default 2. */
  factor?: number;
  /** Default 30000. */
  maxMs?: number;
}

export type PullBackoff = ExponentialBackoff | readonly number[];

export interface WorkerConfig {
  servers?: string | readonly string[];
  name?: string;
  auth?: AuthConfig;
  tls?: TlsConfig;
  /** Lease length. The worker extends it with a heartbeat at a third of this value. Default 30000. */
  ackWaitMs?: number;
  logger?: Logger;
  /** Delay between pulls after a pull fails. Default exponential, 500ms to 30s. */
  pullBackoff?: PullBackoff;
  /** Stores complete task results. Default: NATS JetStream. */
  resultStore?: ResultStore;
}

export interface ResultStore {
  get(key: ResultKey): Promise<TaskResult | undefined>;
  /** Stores only when the key is empty, then returns the result that owns the key. */
  putIfAbsent(key: ResultKey, result: TaskResult): Promise<TaskResult>;
}

export interface RunningWorker {
  /** Stops pulling, cancels contexts, waits for handlers, then drains the native connection. */
  stop(): Promise<void>;
}

interface Registration {
  item: AnyTask | AnyWorkflow;
  concurrency: number;
}

interface Invocation {
  invocationId: string;
  taskId: string;
  runId: string;
  workflowId?: string;
  step: number;
  attempt: number;
  input: unknown;
}

interface BridgeResult {
  ok: boolean;
  output?: unknown;
  error?: { name: string; message: string; nonRetryable: boolean };
}

type ResultStoreRequest =
  | { operation: "get"; key: ResultKey }
  | { operation: "putIfAbsent"; key: ResultKey; result: TaskResult };

type ResultStoreResponse =
  | { ok: true; value: TaskResult | null }
  | { ok: false; error: { kind: "backend" | "serialization"; message: string } };

interface NativeRunningWorker {
  stop(): Promise<void>;
}

interface NativeModule {
  startWorker(
    config: Buffer,
    registrations: Buffer,
    dispatch: (payload: Buffer) => Promise<Buffer>,
    cancel: (invocationId: Buffer) => void,
    log: (record: Buffer) => void,
    resultStore?: (payload: Buffer) => Promise<Buffer>,
  ): Promise<NativeRunningWorker>;
}

const DEFAULT_CONCURRENCY = 10;

export class Worker {
  private readonly registrations: readonly Registration[];

  constructor(
    private readonly config: WorkerConfig,
    registrations: readonly Registrable[],
  ) {
    const byKey = new Map<string, Registration>();
    for (const registration of registrations) {
      const item = registration.task ?? registration.workflow;
      if (!item) throw new Error("a registration must contain a task or workflow");
      const concurrency =
        item.kind === "task" ? (registration.concurrency ?? DEFAULT_CONCURRENCY) : 1;
      if (!Number.isInteger(concurrency) || concurrency < 1) {
        throw new Error(`concurrency must be an integer >= 1, got ${concurrency}`);
      }
      const key = `${item.kind}:${item.id}`;
      if (byKey.has(key)) {
        throw new Error(`duplicate ${item.kind} id "${item.id}"`);
      }
      byKey.set(key, { item, concurrency });
    }
    this.registrations = [...byKey.values()];
  }

  async start(): Promise<RunningWorker> {
    if (this.registrations.length === 0) {
      throw new Error("provide at least one task or workflow");
    }
    const { logger = consoleLogger, resultStore, ...config } = this.config;
    validateConfig(config);
    const tasks = new Map<string, AnyTask>();
    const nativeTasks: unknown[] = [];
    const nativeWorkflows: unknown[] = [];
    for (const { item, concurrency } of this.registrations) {
      if (item.kind === "task") {
        tasks.set(item.id, item);
        nativeTasks.push({
          id: item.id,
          version: item.version,
          retry: item.retry,
          timeoutMs: item.timeoutMs,
          concurrency,
        });
      } else {
        nativeWorkflows.push({
          id: item.id,
          steps: item.tasks.map(({ task, workflowPath }) => ({
            taskId: task.id,
            taskVersion: task.version,
            workflowPath,
          })),
        });
      }
    }

    const controllers = new Map<string, AbortController>();
    const dispatch = async (payload: Buffer): Promise<Buffer> => {
      const invocation = JSON.parse(payload.toString("utf8")) as Invocation;
      const task = tasks.get(invocation.taskId);
      if (!task) {
        return encodeResult({
          ok: false,
          error: {
            name: "TaskNotRegisteredError",
            message: `task "${invocation.taskId}" is not registered in this Bun worker`,
            nonRetryable: false,
          },
        });
      }
      const controller = new AbortController();
      controllers.set(invocation.invocationId, controller);
      const log = prefixed(
        logger,
        `[${task.id} ${invocation.runId}#${invocation.step} attempt ${invocation.attempt}]`,
      );
      const context: TaskContext = {
        taskId: task.id,
        runId: invocation.runId,
        workflowId: invocation.workflowId,
        step: invocation.step,
        attempt: invocation.attempt,
        signal: controller.signal,
        ...log,
      };
      try {
        const input = await validateInput(task.id, task.input, invocation.input);
        const output = await task.run(input, context);
        return encodeResult({ ok: true, output: output ?? null });
      } catch (error) {
        return encodeResult({
          ok: false,
          error: {
            name: error instanceof Error ? error.name : "Error",
            message: error instanceof Error ? error.message : String(error),
            nonRetryable: isNonRetryable(error),
          },
        });
      } finally {
        controllers.delete(invocation.invocationId);
      }
    };
    const cancel = (payload: Buffer): void => {
      controllers.get(payload.toString("utf8"))?.abort();
    };
    const nativeLog = (payload: Buffer): void => {
      const record = JSON.parse(payload.toString("utf8")) as {
        level: "info" | "warn" | "error";
        message: string;
      };
      logger[record.level](record.message);
    };
    const nativeResultStore = resultStore
      ? (payload: Buffer) => dispatchResultStore(resultStore, payload)
      : undefined;
    const running = await loadNative().startWorker(
      Buffer.from(JSON.stringify(normalizeConfig(config))),
      Buffer.from(JSON.stringify({ tasks: nativeTasks, workflows: nativeWorkflows })),
      dispatch,
      cancel,
      nativeLog,
      nativeResultStore,
    );
    return { stop: () => running.stop() };
  }
}

async function dispatchResultStore(store: ResultStore, payload: Buffer): Promise<Buffer> {
  let request: ResultStoreRequest;
  try {
    request = JSON.parse(payload.toString("utf8")) as ResultStoreRequest;
  } catch (error) {
    return encodeStoreError("serialization", error);
  }
  try {
    switch (request.operation) {
      case "get":
        return encodeStoreValue((await store.get(request.key)) ?? null);
      case "putIfAbsent":
        return encodeStoreValue(await store.putIfAbsent(request.key, request.result));
      default:
        return encodeStoreError("serialization", "unknown result store operation");
    }
  } catch (error) {
    return encodeStoreError("backend", error);
  }
}

function encodeStoreValue(value: TaskResult | null): Buffer {
  try {
    return Buffer.from(JSON.stringify({ ok: true, value } satisfies ResultStoreResponse));
  } catch (error) {
    return encodeStoreError("serialization", error);
  }
}

function encodeStoreError(kind: "backend" | "serialization", error: unknown): Buffer {
  return Buffer.from(
    JSON.stringify({
      ok: false,
      error: {
        kind,
        message: error instanceof Error ? error.message : String(error),
      },
    } satisfies ResultStoreResponse),
  );
}

function encodeResult(result: BridgeResult): Buffer {
  try {
    return Buffer.from(JSON.stringify(result));
  } catch (error) {
    return Buffer.from(
      JSON.stringify({
        ok: false,
        error: {
          name: "SerializationError",
          message: error instanceof Error ? error.message : String(error),
          nonRetryable: false,
        },
      } satisfies BridgeResult),
    );
  }
}

function normalizeConfig(config: Omit<WorkerConfig, "logger" | "resultStore">): unknown {
  return {
    ...config,
    servers:
      config.servers === undefined
        ? ["nats://localhost:4222"]
        : typeof config.servers === "string"
          ? [config.servers]
          : [...config.servers],
  };
}

function validateConfig(config: Omit<WorkerConfig, "logger" | "resultStore">): void {
  if (
    config.ackWaitMs !== undefined &&
    (!Number.isInteger(config.ackWaitMs) || config.ackWaitMs < 3)
  ) {
    throw new Error("ackWaitMs must be an integer >= 3");
  }
  if (config.tls && Boolean(config.tls.certFile) !== Boolean(config.tls.keyFile)) {
    throw new Error("tls.certFile and tls.keyFile must be set together");
  }
  if (Array.isArray(config.pullBackoff) && config.pullBackoff.length === 0) {
    throw new Error("pullBackoff: the schedule must have at least one entry");
  }
}

let loadedNative: NativeModule | undefined;
function loadNative(): NativeModule {
  if (loadedNative) return loadedNative;
  const require = createRequire(import.meta.url);
  loadedNative = require("../native/index.js") as NativeModule;
  return loadedNative;
}
