import { HISTORY_STREAM } from "@tresle/tasks/internal";
import { readHistory, type JetStream } from "./nats.ts";
import type { RunListResponse, RunSummary, TaskStatus } from "./types.ts";

/**
 * Reads the full history stream and returns one summary for each workflow run, newest first.
 * A run without a `workflow_started` event (a task triggered on its own) is not in the list.
 */
export async function loadRunList(js: JetStream): Promise<RunSummary[]> {
  const { state } = await js.manager.streams.info(HISTORY_STREAM);
  const runs = new Map<string, RunSummary>();
  // runId -> nodeId -> last known status of that task
  const taskStatuses = new Map<string, Map<string, TaskStatus>>();

  for await (const { runId, value } of readHistory(js.client, state.messages)) {
    if (!("type" in value)) {
      // A terminal receipt. Only receipts that have a node belong to a run graph.
      if (value.node) statusesOf(taskStatuses, runId).set(value.node.nodeId, value.status);
      continue;
    }
    switch (value.type) {
      case "workflow_started":
        runs.set(runId, {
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
        const run = runs.get(runId);
        if (!run) break;
        run.status = value.type === "workflow_completed" ? "completed" : "failed";
        run.finishedAt = value.at;
        break;
      }
      case "task_started":
      case "task_retrying": {
        // The receipt comes after the task start events, so do not replace a receipt.
        const statuses = statusesOf(taskStatuses, runId);
        if (!statuses.has(value.node.nodeId)) statuses.set(value.node.nodeId, "running");
        break;
      }
    }
  }

  for (const run of runs.values()) {
    const statuses = [...(taskStatuses.get(run.runId)?.values() ?? [])];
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

/** Returns the task status map of the run, and creates it if it does not exist. */
function statusesOf(
  taskStatuses: Map<string, Map<string, TaskStatus>>,
  runId: string,
): Map<string, TaskStatus> {
  let statuses = taskStatuses.get(runId);
  if (!statuses) {
    statuses = new Map();
    taskStatuses.set(runId, statuses);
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
