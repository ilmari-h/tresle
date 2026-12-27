import type { AnyTask, AnyWorkflow, ResultKey, TaskContext, TaskResult } from "@tresle/tasks";
import { assertValidProjectId, isNonRetryable, validateInput } from "@tresle/tasks/internal";
import { createRequire } from "node:module";
import { consoleLogger, scoped, taskScope, type Logger } from "./logger.ts";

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

export interface WorkerProject {
  readonly project: string;
  readonly tasks: readonly Registrable[];
  readonly connection: ConnectionConfig;
  /** Stores the complete task results of this project. Default: NATS JetStream. */
  readonly resultStore?: ResultStore;
}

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

export interface ConnectionConfig {
  servers?: string | readonly string[];
  name?: string;
  auth?: AuthConfig;
  tls?: TlsConfig;
}

export interface WorkerConfig {
  /** Maximum duration in ms of each task attempt. A task can set only a shorter `timeoutMs`. Default: no limit. */
  globalTaskTimeoutMs?: number;
  /** Lease length. The worker extends it with a heartbeat at a third of this value. Default 30000. */
  ackWaitMs?: number;
  logger?: Logger;
  /** Delay between pulls after a pull fails. Default exponential, 500ms to 30s. */
  pullBackoff?: PullBackoff;
}

export interface ResultStore {
  get(key: ResultKey): Promise<TaskResult | undefined>;
  /** Stores only when the key is empty, then returns the result that owns the key. */
  putIfAbsent(key: ResultKey, result: TaskResult): Promise<TaskResult>;
  /** The worker and the tresle server use this only for their check-in probes. */
  delete(key: ResultKey): Promise<void>;
}

export interface RunningWorker {
  /** Stops pulling, cancels contexts, waits for handlers, then drains the native connection. */
  stop(): Promise<void>;
}

interface Registration {
  project: string;
  item: AnyTask | AnyWorkflow;
  concurrency: number;
}

interface Invocation {
  invocationId: string;
  projectId: string;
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
  | { operation: "putIfAbsent"; key: ResultKey; result: TaskResult }
  | { operation: "delete"; key: ResultKey };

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
    runTask: (payload: Buffer) => Promise<Buffer>,
    cancel: (invocationId: Buffer) => void,
    log: (record: Buffer) => void,
    resultStore: ((payload: Buffer) => Promise<Buffer>) | undefined,
    skipCheckIn: boolean,
  ): Promise<NativeRunningWorker>;
}

const DEFAULT_CONCURRENCY = 10;

let skipCheckIn: (worker: Worker) => void;

/** Starts `worker` without the check-in with the tresle server. For the tests of this repository. */
export function unsafeSkipCheckIn(worker: Worker): Worker {
  skipCheckIn(worker);
  return worker;
}

export class Worker {
  #skipCheckIn = false;

  static {
    skipCheckIn = (worker) => {
      worker.#skipCheckIn = true;
    };
  }

  private readonly registrations: readonly Registration[];
  private readonly connections = new Map<string, ConnectionConfig>();
  private readonly stores = new Map<string, ResultStore>();

  constructor(
    private readonly config: WorkerConfig,
    projects: readonly WorkerProject[],
  ) {
    const byKey = new Map<string, Registration>();
    for (const { project, tasks, connection, resultStore } of projects) {
      assertValidProjectId(project);
      if (this.connections.has(project)) throw new Error(`duplicate project "${project}"`);
      validateConnection(connection);
      this.connections.set(project, connection);
      if (resultStore) this.stores.set(project, resultStore);
      for (const registration of tasks) {
        const item = registration.task ?? registration.workflow;
        if (!item) throw new Error("a registration must contain a task or workflow");
        const concurrency =
          item.kind === "task" ? (registration.concurrency ?? DEFAULT_CONCURRENCY) : 1;
        if (!Number.isInteger(concurrency) || concurrency < 1) {
          throw new Error(`concurrency must be an integer >= 1, got ${concurrency}`);
        }
        const key = `${project}/${item.kind}:${item.id}`;
        if (byKey.has(key)) {
          throw new Error(`duplicate ${item.kind} id "${item.id}" in project "${project}"`);
        }
        byKey.set(key, { project, item, concurrency });
      }
    }
    this.registrations = [...byKey.values()];
  }

  async start(): Promise<RunningWorker> {
    if (this.registrations.length === 0) {
      throw new Error("provide at least one task or workflow");
    }
    const { logger = consoleLogger, ...config } = this.config;
    validateConfig(config);
    const tasks = new Map<string, AnyTask>();
    const nativeProjects = new Map<
      string,
      {
        project: string;
        connection: unknown;
        customResultStore: boolean;
        tasks: unknown[];
        workflows: unknown[];
      }
    >();
    for (const [project, connection] of this.connections) {
      nativeProjects.set(project, {
        project,
        connection: normalizeConnection(connection),
        customResultStore: this.stores.has(project),
        tasks: [],
        workflows: [],
      });
    }
    for (const { project, item, concurrency } of this.registrations) {
      const native = nativeProjects.get(project)!;
      if (item.kind === "task") {
        tasks.set(taskKey(project, item.id), item);
        native.tasks.push({
          id: item.id,
          version: item.version,
          retry: item.retry,
          timeoutMs: item.timeoutMs,
          concurrency,
        });
      } else {
        native.workflows.push({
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
    const runTask = async (payload: Buffer): Promise<Buffer> => {
      const invocation = JSON.parse(payload.toString("utf8")) as Invocation;
      const task = tasks.get(taskKey(invocation.projectId, invocation.taskId));
      if (!task) {
        return encodeResult({
          ok: false,
          error: {
            name: "TaskNotRegisteredError",
            message: `task "${invocation.taskId}" of project "${invocation.projectId}" is not registered in this Bun worker`,
            nonRetryable: false,
          },
        });
      }
      const controller = new AbortController();
      controllers.set(invocation.invocationId, controller);
      const log = scoped(logger, taskScope(invocation.projectId, task.id, invocation.runId));
      const context: TaskContext = {
        projectId: invocation.projectId,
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
        scope: string;
        message: string;
      };
      logger[record.level](`${record.scope} ${record.message}`);
    };
    const stores = this.stores;
    const nativeResultStore =
      stores.size > 0 ? (payload: Buffer) => dispatchResultStore(stores, payload) : undefined;
    const running = await loadNative().startWorker(
      Buffer.from(JSON.stringify(config)),
      Buffer.from(JSON.stringify([...nativeProjects.values()])),
      runTask,
      cancel,
      nativeLog,
      nativeResultStore,
      this.#skipCheckIn,
    );
    // The native callbacks do not keep the process alive. This timer does, until stop() ends.
    const keepAlive = setInterval(() => {}, 2 ** 31 - 1);
    return {
      stop: async () => {
        try {
          await running.stop();
        } finally {
          clearInterval(keepAlive);
        }
      },
    };
  }
}

function taskKey(project: string, taskId: string): string {
  return `${project}/${taskId}`;
}

async function dispatchResultStore(
  stores: ReadonlyMap<string, ResultStore>,
  payload: Buffer,
): Promise<Buffer> {
  let request: ResultStoreRequest;
  try {
    request = JSON.parse(payload.toString("utf8")) as ResultStoreRequest;
  } catch (error) {
    return encodeStoreError("serialization", error);
  }
  const store = stores.get(request.key.projectId);
  if (!store) {
    return encodeStoreError("backend", `project "${request.key.projectId}" has no result store`);
  }
  try {
    switch (request.operation) {
      case "get":
        return encodeStoreValue((await store.get(request.key)) ?? null);
      case "putIfAbsent":
        return encodeStoreValue(await store.putIfAbsent(request.key, request.result));
      case "delete":
        await store.delete(request.key);
        return encodeStoreValue(null);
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
          nonRetryable: true,
        },
      } satisfies BridgeResult),
    );
  }
}

function normalizeConnection(config: ConnectionConfig): unknown {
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

function validateConfig(config: Omit<WorkerConfig, "logger">): void {
  if (
    config.globalTaskTimeoutMs !== undefined &&
    (!Number.isSafeInteger(config.globalTaskTimeoutMs) || config.globalTaskTimeoutMs < 1)
  ) {
    throw new Error("globalTaskTimeoutMs must be an integer from 1 to Number.MAX_SAFE_INTEGER");
  }
  if (
    config.ackWaitMs !== undefined &&
    (!Number.isInteger(config.ackWaitMs) || config.ackWaitMs < 3)
  ) {
    throw new Error("ackWaitMs must be an integer >= 3");
  }
  if (Array.isArray(config.pullBackoff) && config.pullBackoff.length === 0) {
    throw new Error("pullBackoff: the schedule must have at least one entry");
  }
}

function validateConnection(config: ConnectionConfig): void {
  if (config.tls && Boolean(config.tls.certFile) !== Boolean(config.tls.keyFile)) {
    throw new Error("tls.certFile and tls.keyFile must be set together");
  }
}

let loadedNative: NativeModule | undefined;
function loadNative(): NativeModule {
  if (loadedNative) return loadedNative;
  const require = createRequire(import.meta.url);
  loadedNative = require("../native/index.cjs") as NativeModule;
  return loadedNative;
}
