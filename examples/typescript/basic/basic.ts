import { task, workflow } from "@tresle/tasks";
import { z } from "zod";

export const sum = task({
  id: "sum",
  input: z.object({ a: z.number(), b: z.number() }),
  run: (input) => ({ someNumber: input.a + input.b }),
});

export const logResult = task({
  id: "log-result",
  input: z.object({ someNumber: z.number() }),
  run: (input, ctx) => {
    ctx.info("we got " + input.someNumber);
  },
});

export const sumWorkflow = workflow({ id: "sum-workflow", run: sum });

export const ourWorkflow = workflow({ id: "our-workflow", run: sumWorkflow.then(logResult) });
