import type {
  AnySchema,
  AnyTask,
  Chain,
  Composable,
  ComposableOutput,
  CompositionCheck,
  Task,
  WorkflowTask,
} from "./task.ts";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import { assertValidId, makeChain, tasksOf } from "./task.ts";
import { workflowVersion } from "./internal.ts";

export interface Workflow<
  Id extends string = string,
  S extends AnySchema = AnySchema,
  Out = unknown,
> {
  readonly kind: "workflow";
  readonly id: Id;
  /** Changes when the order of the steps or the version of a step changes. */
  readonly version: string;
  readonly input: S;
  readonly steps: readonly AnyTask[];
  readonly tasks: readonly WorkflowTask[];
  /** Type-only marker for the final output. */
  readonly "~output"?: Out;
  then<N extends Composable>(next: N & CompositionCheck<Out, N>): Chain<S, ComposableOutput<N>>;
}

export type AnyWorkflow = Workflow<string, any, any>;
export type WorkflowInput<T extends AnyWorkflow> = StandardSchemaV1.InferInput<T["input"]>;
export type WorkflowOutput<T extends AnyWorkflow> =
  T extends Workflow<string, any, infer Out> ? Out : never;

export function workflow<const Id extends string, S extends AnySchema, Out>(def: {
  id: Id;
  run: Chain<S, Out> | Task<string, S, Out> | Workflow<string, S, Out>;
}): Workflow<Id, S, Awaited<Out>> {
  assertValidId("workflow id", def.id);
  const source = def.run.kind === "chain" ? def.run.tasks : tasksOf(def.run);
  const tasks = source.map(({ task, workflowPath }) => ({
    task,
    workflowPath: [def.id, ...workflowPath],
  }));
  const steps = tasks.map(({ task }) => task);
  const first = steps[0];
  if (!first) throw new Error(`workflow "${def.id}" has no steps`);
  return {
    kind: "workflow",
    id: def.id,
    version: workflowVersion(
      tasks.map(({ task, workflowPath }) => ({
        taskId: task.id,
        taskVersion: task.version,
        workflowPath,
      })),
    ),
    input: first.input as S,
    steps,
    tasks,
    then: (next) => makeChain<S, ComposableOutput<typeof next>>([...tasks, ...tasksOf(next)]),
  };
}
