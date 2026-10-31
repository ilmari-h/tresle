import { expect, expectTypeOf, test } from "bun:test";
import { task, workflow, type Client, type TriggerInput } from "@trestle/tasks";
import { z } from "zod";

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

test("trigger rejects wrong input", () => {
  const check = (client: Client) => {
    // @ts-expect-error b is missing
    void client.trigger(sum, { a: 1 });
    // @ts-expect-error a is a string
    void client.trigger(workflow({ id: "types-wf2", run: sum }), { a: "1", b: 2 });
  };
  expect(check).toBeFunction();
});

test("invalid ids throw", () => {
  expect(() => task({ id: "a.b", input: z.object({}), run: () => {} })).toThrow(/invalid task id/);
});
