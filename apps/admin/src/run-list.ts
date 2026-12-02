import { HISTORY_STREAM } from "@tresle/tasks/internal";
import { readHistory, type JetStream } from "./nats.ts";
import type { RunListResponse, RunSummary, TaskStatus } from "./types.ts";

/**
 * Reads the full history stream and returns one summary for each workflow run, newest first.
 * A run without a `workflow_started` event (a task triggered on its own) is not in the list.
 */
export async function loadRunList(js: JetStream): Promise<RunSummary[]> {
  const { state } = await js.manager.streams.info(HISTORY_STREAM);
  // Both maps use the key `<projectId>/<runId>`.
  const runs = new Map<string, RunSummary>();
  // run -> nodeId -> last known status of that task
  const taskStatuses = new Map<string, Map<string, TaskStatus>>();

  for await (const { projectId, runId, value } of readHistory(js.client, state.messages)) {
    const run = runKey(projectId, runId);
    if (!("type" in value)) {
      // A terminal receipt. Only receipts that have a node belong to a run graph.
      if (value.node) statusesOf(taskStatuses, run).set(value.node.nodeId, value.status);
      continue;
    }
    switch (value.type) {
      case "workflow_started":
        runs.set(run, {
          projectId,
          runId,
          workflowId: value.workflowId,
          status: "running",
          startedAt: value.at,
          completed: 0,
          failed: 0,
          total: 0,
        });
        break;
      case "workflow_completed":
      case "workflow_failed": {
        const summary = runs.get(run);
        if (!summary) break;
        summary.status = value.type === "workflow_completed" ? "completed" : "failed";
        summary.finishedAt = value.at;
        break;
      }
      case "task_started":
      case "task_retrying": {
        // The receipt comes after the task start events, so do not replace a receipt.
        const statuses = statusesOf(taskStatuses, run);
        if (!statuses.has(value.node.nodeId)) statuses.set(value.node.nodeId, "running");
        break;
      }
    }
  }

  for (const run of runs.values()) {
    const statuses = [...(taskStatuses.get(runKey(run.projectId, run.runId))?.values() ?? [])];
    run.completed = statuses.filter((status) => status === "completed").length;
    run.failed = statuses.filter((status) => status === "failed").length;
    run.total = statuses.length;
  }
  return [...runs.values()].sort((a, b) => b.startedAt.localeCompare(a.startedAt));
}

/**
 * Returns `limit` runs from the list, from the position in `cursor`.
 * `nextCursor` is the position of the next page, or undefined on the last page.
 */
export function pageOf(runs: RunSummary[], limit: number, cursor?: string): RunListResponse {
  const offset = cursor ? decodeCursor(cursor) : 0;
  const page = runs.slice(offset, offset + limit);
  const nextOffset = offset + page.length;
  return {
    runs: page,
    nextCursor: nextOffset < runs.length ? encodeCursor(nextOffset) : undefined,
  };
}

function runKey(projectId: string, runId: string): string {
  return `${projectId}/${runId}`;
}

/** Returns the task status map of the run, and creates it if it does not exist. */
function statusesOf(
  taskStatuses: Map<string, Map<string, TaskStatus>>,
  run: string,
): Map<string, TaskStatus> {
  let statuses = taskStatuses.get(run);
  if (!statuses) {
    statuses = new Map();
    taskStatuses.set(run, statuses);
  }
  return statuses;
}

/** Turns a list position into an opaque cursor string. */
function encodeCursor(offset: number): string {
  return Buffer.from(String(offset)).toString("base64url");
}

/** Turns a cursor string back into a list position. A bad cursor gives position 0. */
function decodeCursor(cursor: string): number {
  return Number(Buffer.from(cursor, "base64url").toString("utf8")) || 0;
}
