import type { JetStream } from "./nats.ts";
import { getRun } from "./run-detail.ts";
import type { RunDetail, RunStatusDetail, TaskStatusDetail, TaskView } from "./types.ts";

export async function getRunStatus(
  js: JetStream,
  projectId: string,
  runId: string,
  nowMs = Date.now(),
): Promise<RunStatusDetail | undefined> {
  const run = await getRun(js, projectId, runId);
  return run ? addDuration(run, nowMs) : undefined;
}

export function addDuration(run: RunDetail, nowMs = Date.now()): RunStatusDetail {
  return {
    ...run,
    durationMs: durationMs(run.startedAt, run.finishedAt, nowMs),
    tasks: run.tasks.map((task) => addTaskDuration(task, nowMs)),
  };
}

function addTaskDuration(task: TaskView, nowMs: number): TaskStatusDetail {
  if (!task.startedAt) return task;
  return { ...task, durationMs: durationMs(task.startedAt, task.finishedAt, nowMs) };
}

function durationMs(startedAt: string, finishedAt: string | undefined, nowMs: number): number {
  const endMs = finishedAt ? Date.parse(finishedAt) : nowMs;
  return Math.max(0, endMs - Date.parse(startedAt));
}
