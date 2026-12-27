import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { TaskContext } from "./context.ts";
import { InputValidationError } from "./errors.ts";
import { assertValidId, assertValidVersion } from "./internal.ts";
import type { AnyWorkflow, WorkflowInput, WorkflowOutput } from "./workflow.ts";

export interface RetryPolicy {
  /** Default 5. */
  maxAttempts?: number;
  /** Starting delay between attempts 1000. */
  initialDelayMs?: number;
  /** Default 60000. */
  maxDelayMs?: number;
  /** Default 2. */
  factor?: number;
}

export type AnySchema = StandardSchemaV1<any, any>;

export interface Idempotency<In> {
  /** Milliseconds. The client rounds it up to whole seconds, minimum 1. */
  ttl: number;
  /** A function gets the raw input that the caller passes to `trigger`. */
  key: string | ((input: In) => string);
}

export interface TaskDefinition<Id extends string, S extends AnySchema, Out> {
  id: Id;
  /** An integer >= 1. Only a worker that registers this version of the task runs its messages. */
  version: number;
  input: S;
  run: (input: StandardSchemaV1.InferOutput<S>, ctx: TaskContext) => Out | Promise<Out>;
  retry?: RetryPolicy;
  /** Per attempt deadline, counts as a retryable failure. The worker can set a lower maximum. Default: none. */
  timeoutMs?: number;
  /** A trigger with the same key inside `ttl` returns the run ID of the first trigger. */
  idempotency?: Idempotency<StandardSchemaV1.InferInput<NoInfer<S>>>;
}

export interface Task<Id extends string = string, S extends AnySchema = AnySchema, Out = unknown> {
  readonly kind: "task";
  readonly id: Id;
  readonly version: number;
  readonly input: S;
  readonly retry: Required<RetryPolicy>;
  readonly timeoutMs: number | undefined;
  readonly idempotency: Idempotency<StandardSchemaV1.InferInput<S>> | undefined;
  readonly run: (input: StandardSchemaV1.InferOutput<S>, ctx: TaskContext) => Out | Promise<Out>;
  then<N extends Composable>(next: N & CompositionCheck<Out, N>): Chain<S, ComposableOutput<N>>;
}

export type AnyTask = Task<string, any, any>;

/** The plain TS type a caller passes. It is the schema input type, so the caller does not need zod. */
export type TaskInput<T extends AnyTask> = StandardSchemaV1.InferInput<T["input"]>;
export type TaskOutput<T extends AnyTask> = Awaited<ReturnType<T["run"]>>;

export type Composable = AnyTask | AnyWorkflow;

export type ComposableInput<T extends Composable> = T extends AnyTask
  ? TaskInput<T>
  : T extends AnyWorkflow
    ? WorkflowInput<T>
    : never;

export type ComposableOutput<T extends Composable> = T extends AnyTask
  ? TaskOutput<T>
  : T extends AnyWorkflow
    ? WorkflowOutput<T>
    : never;

export type CompositionCheck<Out, N extends Composable> = [Awaited<Out>] extends [
  ComposableInput<N>,
]
  ? unknown
  : {
      "~error": "the output of the previous step does not match the input of the next task or workflow";
      previousOutput: Awaited<Out>;
      expectedInput: ComposableInput<N>;
    };

export interface WorkflowTask {
  readonly task: AnyTask;
  readonly workflowPath: readonly string[];
}

export interface Chain<S extends AnySchema = AnySchema, Out = unknown> {
  readonly kind: "chain";
  readonly steps: readonly AnyTask[];
  readonly tasks: readonly WorkflowTask[];
  then<N extends Composable>(next: N & CompositionCheck<Out, N>): Chain<S, ComposableOutput<N>>;
}

export { assertValidId, assertValidVersion } from "./internal.ts";

export const DEFAULT_RETRY: Required<RetryPolicy> = {
  maxAttempts: 5,
  initialDelayMs: 1000,
  maxDelayMs: 60_000,
  factor: 2,
};

export function task<const Id extends string, S extends AnySchema, Out>(
  def: TaskDefinition<Id, S, Out>,
): Task<Id, S, Out> {
  assertValidId("task id", def.id);
  assertValidVersion(`task "${def.id}"`, def.version);
  const retry = { ...DEFAULT_RETRY, ...def.retry };
  if (retry.maxAttempts < 1)
    throw new Error(`task "${def.id}": retry.maxAttempts must be at least 1`);
  const self: Task<Id, S, Out> = {
    kind: "task",
    id: def.id,
    version: def.version,
    input: def.input,
    retry,
    timeoutMs: def.timeoutMs,
    idempotency: checkIdempotency(`task "${def.id}"`, def.idempotency),
    run: def.run,
    then: (next) => makeChain([...tasksOf(self), ...tasksOf(next)]),
  };
  return self;
}

/** Throws when a key function returns a value that is not a string. */
export function idempotencyKey(
  targetId: string,
  idempotency: Idempotency<unknown>,
  input: unknown,
): string {
  const key = typeof idempotency.key === "function" ? idempotency.key(input) : idempotency.key;
  if (typeof key !== "string") {
    throw new Error(`"${targetId}": idempotency.key must return a string, got ${typeof key}`);
  }
  return key;
}

export function checkIdempotency<In>(
  owner: string,
  idempotency: Idempotency<In> | undefined,
): Idempotency<In> | undefined {
  if (!idempotency) return undefined;
  const { ttl, key } = idempotency;
  if (!Number.isFinite(ttl) || ttl <= 0) {
    throw new Error(`${owner}: idempotency.ttl must be a finite number of milliseconds > 0`);
  }
  if (typeof key !== "string" && typeof key !== "function") {
    throw new Error(`${owner}: idempotency.key must be a string or a function`);
  }
  return { ttl, key };
}

export function makeChain<S extends AnySchema, Out>(tasks: readonly WorkflowTask[]): Chain<S, Out> {
  return {
    kind: "chain",
    steps: tasks.map(({ task }) => task),
    tasks,
    then: (next) => makeChain<S, ComposableOutput<typeof next>>([...tasks, ...tasksOf(next)]),
  };
}

export function tasksOf(item: Composable): readonly WorkflowTask[] {
  return item.kind === "workflow" ? item.tasks : [{ task: item, workflowPath: [] }];
}

export async function validateInput<S extends AnySchema>(
  taskId: string,
  schema: S,
  value: unknown,
): Promise<StandardSchemaV1.InferOutput<S>> {
  const result = await schema["~standard"].validate(value);
  if (result.issues) throw new InputValidationError(taskId, result.issues);
  return result.value;
}
