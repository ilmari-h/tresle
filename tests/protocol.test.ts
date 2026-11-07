import { expect, test } from "bun:test";
import {
  consumerNames,
  Header,
  makeHeaders,
  makeTriggerHeaders,
  msgIds,
  readHeaders,
  subjects,
} from "@tresle/tasks/internal";
import fixture from "./fixtures/protocol.json";

test("the TypeScript protocol matches the shared fixture", () => {
  expect(subjects.task(fixture.taskId)).toBe(fixture.subjects.task);
  expect(subjects.history(fixture.runId, fixture.step)).toBe(fixture.subjects.history);
  expect(subjects.result({ runId: fixture.runId, executionId: String(fixture.step) })).toBe(
    fixture.subjects.result,
  );
  expect(consumerNames.task(fixture.taskId)).toBe(fixture.consumers.task);
  expect(msgIds.step(fixture.runId, fixture.step)).toBe(fixture.messageIds.step);
  const headers = makeHeaders({
    runId: fixture.runId,
    step: fixture.step,
    workflowId: fixture.workflowId,
  });
  expect(headers.get("Tresle-Node")).toBe("");
  expect(headers.get("Tresle-Next")).toBe("");
  for (const [name, value] of Object.entries(fixture.headers)) {
    expect(headers.get(name)).toBe(value);
  }
});

test("workflow starts have an explicit marker", () => {
  const headers = makeTriggerHeaders(fixture.runId, fixture.workflowId);
  expect(headers.get(Header.WorkflowStart)).toBe("true");
  expect(readHeaders(headers).workflowStart).toBeTrue();
});

test("task triggers do not set task metadata", () => {
  const headers = makeTriggerHeaders("run-1");
  expect(headers.get(Header.RunId)).toBe("run-1");
  expect(headers.get(Header.Step)).toBe("");
});

test("workflow continuations cannot use step zero", () => {
  const headers = makeHeaders({ runId: "run-1", workflowId: "workflow-1", step: 0 });
  expect(() => readHeaders(headers)).toThrow(/cannot use step zero/);
});
