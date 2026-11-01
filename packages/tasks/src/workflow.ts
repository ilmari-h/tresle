import type {
  AnySchema,
  AnyTask,
  Chain,
  Composable,
  ComposableOutput,
  CompositionCheck,
  Task,
} from "./task.ts";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import { assertValidId, makeChain, stepsOf } from "./task.ts";

export interface Workflow<Id extends string = string, S extends AnySchema = AnySchema, Out = unknown> {
  readonly kind: "workflow";
  readonly id: Id;
  readonly input: S;
  readonly steps: readonly AnyTask[];
  /** Type-only marker for the final output. */
  readonly "~output"?: Out;
  then<N extends Composable>(next: N & CompositionCheck<Out, N>): Chain<S, ComposableOutput<N>>;
}

export type AnyWorkflow = Workflow<string, any, any>;
export type WorkflowInput<T extends AnyWorkflow> = StandardSchemaV1.InferInput<T["input"]>;
export type WorkflowOutput<T extends AnyWorkflow> = T extends Workflow<string, any, infer Out> ? Out : never;

export function workflow<const Id extends string, S extends AnySchema, Out>(def: {
  id: Id;
  run: Chain<S, Out> | Task<string, S, Out> | Workflow<string, S, Out>;
}): Workflow<Id, S, Awaited<Out>> {
  assertValidId("workflow", def.id);
  const steps = def.run.kind === "task" ? [def.run] : def.run.steps;
  const first = steps[0];
  if (!first) throw new Error(`workflow "${def.id}" has no steps`);
  return {
    kind: "workflow",
    id: def.id,
    input: first.input as S,
    steps,
    then: (next) => makeChain<S, ComposableOutput<typeof next>>([...steps, ...stepsOf(next)]),
  };
}
