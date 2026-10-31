import type { AnySchema, AnyTask, Chain, Task } from "./task.ts";
import { assertValidId } from "./task.ts";

export interface Workflow<Id extends string = string, S extends AnySchema = AnySchema, Out = unknown> {
  readonly kind: "workflow";
  readonly id: Id;
  readonly input: S;
  readonly steps: readonly AnyTask[];
  /** Type-only marker for the final output. */
  readonly "~output"?: Out;
}

export type AnyWorkflow = Workflow<string, any, any>;

export function workflow<const Id extends string, S extends AnySchema, Out>(def: {
  id: Id;
  run: Chain<S, Out> | Task<string, S, Out>;
}): Workflow<Id, S, Awaited<Out>> {
  assertValidId("workflow", def.id);
  const steps = def.run.kind === "chain" ? def.run.steps : [def.run];
  const first = steps[0];
  if (!first) throw new Error(`workflow "${def.id}" has no steps`);
  return { kind: "workflow", id: def.id, input: first.input as S, steps };
}
