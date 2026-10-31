import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { TaskContext } from "./context.ts";
import { InputValidationError } from "./errors.ts";

export interface RetryPolicy {
  /** Total attempts, the first one included. Default 5. */
  maxAttempts?: number;
  /** Default 1000. */
  initialDelayMs?: number;
  /** Default 60000. */
  maxDelayMs?: number;
  /** Default 2. */
  factor?: number;
}

export type AnySchema = StandardSchemaV1<any, any>;

export interface TaskDefinition<Id extends string, S extends AnySchema, Out> {
  id: Id;
  input: S;
  run: (input: StandardSchemaV1.InferOutput<S>, ctx: TaskContext) => Out | Promise<Out>;
  retry?: RetryPolicy;
  /** Per attempt. A timeout aborts `ctx.signal` and counts as a retryable failure. Default: none. */
  timeoutMs?: number;
}

export interface Task<Id extends string = string, S extends AnySchema = AnySchema, Out = unknown> {
  readonly kind: "task";
  readonly id: Id;
  readonly input: S;
  readonly retry: Required<RetryPolicy>;
  readonly timeoutMs: number | undefined;
  readonly run: (input: StandardSchemaV1.InferOutput<S>, ctx: TaskContext) => Out | Promise<Out>;
  then<N extends AnyTask>(next: N & ChainCheck<Out, N>): Chain<S, TaskOutput<N>>;
}

export type AnyTask = Task<string, any, any>;

/** The plain TS type a caller passes. It is the schema input type, so the caller does not need zod. */
export type TaskInput<T extends AnyTask> = StandardSchemaV1.InferInput<T["input"]>;
export type TaskOutput<T extends AnyTask> = Awaited<ReturnType<T["run"]>>;

type ChainCheck<Out, N extends AnyTask> = [Awaited<Out>] extends [TaskInput<N>]
  ? unknown
  : {
      "~error": "the output of the previous step does not match the input of this task";
      previousOutput: Awaited<Out>;
      expectedInput: TaskInput<N>;
    };

export interface Chain<S extends AnySchema = AnySchema, Out = unknown> {
  readonly kind: "chain";
  readonly steps: readonly AnyTask[];
  then<N extends AnyTask>(next: N & ChainCheck<Out, N>): Chain<S, TaskOutput<N>>;
}

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;

export function assertValidId(kind: string, id: string): void {
  if (!ID_PATTERN.test(id)) {
    throw new Error(`invalid ${kind} id "${id}": use only letters, digits, "_" and "-", and start with a letter or digit`);
  }
}

export const DEFAULT_RETRY: Required<RetryPolicy> = {
  maxAttempts: 5,
  initialDelayMs: 1000,
  maxDelayMs: 60_000,
  factor: 2,
};

export function task<const Id extends string, S extends AnySchema, Out>(
  def: TaskDefinition<Id, S, Out>,
): Task<Id, S, Out> {
  assertValidId("task", def.id);
  const retry = { ...DEFAULT_RETRY, ...def.retry };
  if (retry.maxAttempts < 1) throw new Error(`task "${def.id}": retry.maxAttempts must be at least 1`);
  const self: Task<Id, S, Out> = {
    kind: "task",
    id: def.id,
    input: def.input,
    retry,
    timeoutMs: def.timeoutMs,
    run: def.run,
    then: (next) => makeChain([self, next]),
  };
  return self;
}

function makeChain(steps: readonly AnyTask[]): Chain<any, any> {
  return {
    kind: "chain",
    steps,
    then: (next) => makeChain([...steps, next]),
  };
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

export function retryDelayMs(policy: Required<RetryPolicy>, attempt: number): number {
  return Math.min(policy.maxDelayMs, policy.initialDelayMs * policy.factor ** (attempt - 1));
}
