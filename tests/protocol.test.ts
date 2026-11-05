import { expect, test } from "bun:test";
import { consumerNames, makeHeaders, msgIds, subjects } from "@tresle/tasks/internal";
import fixture from "./fixtures/protocol.json";

test("the TypeScript protocol matches the shared fixture", () => {
  expect(subjects.task(fixture.taskId)).toBe(fixture.subjects.task);
  expect(subjects.workflow(fixture.workflowId)).toBe(fixture.subjects.workflow);
  expect(subjects.history(fixture.runId, fixture.step)).toBe(fixture.subjects.history);
  expect(consumerNames.task(fixture.taskId)).toBe(fixture.consumers.task);
  expect(consumerNames.workflow(fixture.workflowId)).toBe(fixture.consumers.workflow);
  expect(msgIds.step(fixture.runId, fixture.step)).toBe(fixture.messageIds.step);
  expect(msgIds.workflow(fixture.runId)).toBe(fixture.messageIds.workflow);
  const headers = makeHeaders({
    runId: fixture.runId,
    step: fixture.step,
    workflowId: fixture.workflowId,
    next: [],
  });
  for (const [name, value] of Object.entries(fixture.headers)) {
    expect(headers.get(name)).toBe(value);
  }
});
