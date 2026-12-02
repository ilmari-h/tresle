import { describe, expect, test } from "bun:test";
import { buildRunDetail } from "./run-detail.ts";
import { addDuration } from "./run-status.ts";
import type { RunDetail } from "./types.ts";

const running: RunDetail = {
  projectId: "test",
  runId: "run-1",
  workflowId: "example",
  status: "running",
  startedAt: "2026-01-01T00:00:00.000Z",
  completed: 0,
  failed: 0,
  total: 1,
  tasks: [
    {
      nodeId: "run-1:0",
      taskId: "example-task",
      workflowPath: ["example"],
      status: "running",
      attempt: 1,
      startedAt: "2026-01-01T00:00:00.250Z",
      input: { value: 1 },
    },
  ],
  workflows: [{ id: "example", path: ["example"], status: "running" }],
};

describe("run status durations", () => {
  test("uses the current time for a running task", () => {
    const status = addDuration(running, Date.parse("2026-01-01T00:00:01.500Z"));

    expect(status.durationMs).toBe(1_500);
    expect(status.tasks[0]?.durationMs).toBe(1_250);
    expect(status.tasks[0]?.input).toEqual({ value: 1 });
  });

  test("uses the finish time for a completed task", () => {
    const completed: RunDetail = {
      ...running,
      status: "completed",
      finishedAt: "2026-01-01T00:00:02.000Z",
      completed: 1,
      tasks: [
        {
          ...running.tasks[0]!,
          status: "completed",
          finishedAt: "2026-01-01T00:00:01.750Z",
          output: { value: 2 },
        },
      ],
      workflows: [{ id: "example", path: ["example"], status: "completed" }],
    };

    const status = addDuration(completed, Date.parse("2026-01-01T00:01:00.000Z"));

    expect(status.durationMs).toBe(2_000);
    expect(status.tasks[0]?.durationMs).toBe(1_500);
  });

  test("reports a directly triggered task as completed", () => {
    const startedAt = "2026-01-01T00:00:00.250Z";
    const finishedAt = "2026-01-01T00:00:01.750Z";
    const node = { nodeId: "run-1:0", step: 0, taskId: "example-task", taskVersion: 1 };
    const run = buildRunDetail("test", "run-1", [
      {
        runId: "run-1",
        value: {
          eventId: "run-1:0:1:task_started",
          runId: "run-1",
          type: "task_started",
          node,
          attempt: 1,
          input: { value: 1 },
          at: startedAt,
        },
      },
      {
        runId: "run-1",
        value: {
          status: "completed",
          output: { value: 2 },
          attempt: 1,
          at: finishedAt,
          node,
        },
      },
    ]);

    expect(addDuration(run)).toMatchObject({
      workflowId: "example-task",
      status: "completed",
      startedAt,
      finishedAt,
      durationMs: 1_500,
    });
  });
});
