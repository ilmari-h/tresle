import { expect, expectTypeOf, test } from "bun:test";
import {
  task,
  workflow,
  type Client,
  type TriggerInput,
  type WorkflowInput,
  type WorkflowOutput,
} from "@tresle/tasks";
import { z } from "zod";
import { Worker } from "@tresle/worker";

const sum = task({
  id: "types-sum",
  input: z.object({ a: z.number(), b: z.number() }),
  run: (input) => ({ someNumber: input.a + input.b }),
});

const logResult = task({
  id: "types-log",
  input: z.object({ someNumber: z.number() }),
  run: (_input, ctx) => ctx.info("x"),
});

const needsString = task({
  id: "types-str",
  input: z.object({ someNumber: z.string() }),
  run: () => {},
});

const withDefault = task({
  id: "types-default",
  input: z.object({ n: z.number().default(1) }),
  run: (input) => input.n,
});

const makeSumInput = task({
  id: "types-make-sum-input",
  input: z.number(),
  run: (n) => ({ a: n, b: n }),
});

const sumWorkflow = workflow({ id: "types-sum-workflow", run: sum });
const stringWorkflow = workflow({ id: "types-string-workflow", run: needsString });
const logWorkflow = workflow({ id: "types-log-workflow", run: logResult });

test("trigger input is the plain schema input type", () => {
  expectTypeOf<TriggerInput<typeof sum>>().toEqualTypeOf<{ a: number; b: number }>();
  expectTypeOf<TriggerInput<typeof withDefault>>().toEqualTypeOf<{ n?: number | undefined }>();
  const wf = workflow({ id: "types-wf", run: sum.then(logResult) });
  expectTypeOf<TriggerInput<typeof wf>>().toEqualTypeOf<{ a: number; b: number }>();
  expect(wf.steps.map((s) => s.id)).toEqual(["types-sum", "types-log"]);
});

test("a chain rejects a step whose input does not match the previous output", () => {
  // @ts-expect-error someNumber is a number, the next step wants a string
  sum.then(needsString);
  // @ts-expect-error logResult returns void
  sum.then(logResult).then(sum);
});

test("tasks, chains, and workflows compose with workflows", () => {
  expectTypeOf<WorkflowInput<typeof sumWorkflow>>().toEqualTypeOf<{ a: number; b: number }>();
  expectTypeOf<WorkflowOutput<typeof sumWorkflow>>().toEqualTypeOf<{ someNumber: number }>();
  expect(makeSumInput.then(sumWorkflow).steps.map((step) => step.id)).toEqual([
    "types-make-sum-input",
    "types-sum",
  ]);
  expect(sumWorkflow.then(logResult).steps.map((step) => step.id)).toEqual([
    "types-sum",
    "types-log",
  ]);
  expect(
    makeSumInput
      .then(sumWorkflow)
      .then(logResult)
      .steps.map((step) => step.id),
  ).toEqual(["types-make-sum-input", "types-sum", "types-log"]);
  expect(
    makeSumInput
      .then(sum)
      .then(logWorkflow)
      .steps.map((step) => step.id),
  ).toEqual(["types-make-sum-input", "types-sum", "types-log"]);
  expect(sumWorkflow.then(logWorkflow).steps.map((step) => step.id)).toEqual([
    "types-sum",
    "types-log",
  ]);
  expect(
    workflow({ id: "types-wrapped-workflow", run: sumWorkflow }).steps.map((step) => step.id),
  ).toEqual(["types-sum"]);
  const parentWorkflow = workflow({
    id: "types-parent-workflow",
    run: sumWorkflow.then(logWorkflow),
  });
  expect(
    parentWorkflow.tasks.map(({ task, workflowPath }) => ({ taskId: task.id, workflowPath })),
  ).toEqual([
    { taskId: sum.id, workflowPath: [parentWorkflow.id, sumWorkflow.id] },
    { taskId: logResult.id, workflowPath: [parentWorkflow.id, logWorkflow.id] },
  ]);

  // @ts-expect-error sum outputs a number field, but the workflow requires a string field
  sum.then(stringWorkflow);
  // @ts-expect-error the workflow outputs a number field, but the next task requires a string field
  sumWorkflow.then(needsString);
});

test("trigger rejects wrong input", () => {
  const check = (client: Client) => {
    // @ts-expect-error b is missing
    void client.trigger(sum, { a: 1 });
    // @ts-expect-error a is a string
    void client.trigger(workflow({ id: "types-wf2", run: sum }), { a: "1", b: 2 });
  };
  expect(check).toBeFunction();
});

test("ID triggers accept unknown input", () => {
  const check = (client: Client) => {
    void client.triggerTask("rust-task", { any: "value" });
    void client.triggerWorkflow("rust-workflow", [1, 2, 3]);
  };
  expect(check).toBeFunction();
});

test("only task registrations accept concurrency", () => {
  const check = () => {
    new Worker({}, [{ task: sum, concurrency: 2 }, { workflow: sumWorkflow }]);
    // @ts-expect-error workflow starts use an internal concurrency limit
    new Worker({}, [{ workflow: sumWorkflow, concurrency: 2 }]);
  };
  expect(check).toBeFunction();
});

test("invalid ids throw", () => {
  expect(() => task({ id: "a.b", input: z.object({}), run: () => {} })).toThrow(/invalid task id/);
});
