import type { HistoryRecord, RunTaskNode } from "@tresle/tasks";

type FailedRecord = Extract<HistoryRecord, { status: "failed" }>;

export type RunStatus = "running" | "completed" | "failed";
/** "running" and "retrying" come from task events. The other values come from terminal receipts. */
export type TaskStatus = "running" | "retrying" | HistoryRecord["status"];

export interface TaskView extends Pick<RunTaskNode, "nodeId" | "taskId" | "parentNodeId"> {
  /** Workflow IDs from the root workflow to the workflow that holds this task. */
  workflowPath: string[];
  status: TaskStatus;
  attempt: number;
  startedAt?: string;
  finishedAt?: string;
  input?: unknown;
  output?: unknown;
  error?: FailedRecord["error"];
}

export interface WorkflowView {
  id: string;
  path: string[];
  status: RunStatus;
  parentNodeId?: string;
}

export interface RunSummary {
  projectId: string;
  runId: string;
  workflowId: string;
  status: RunStatus;
  startedAt: string;
  finishedAt?: string;
  completed: number;
  failed: number;
  total: number;
}

export interface RunDetail extends RunSummary {
  input?: unknown;
  tasks: TaskView[];
  workflows: WorkflowView[];
}

export type TaskStatusDetail = TaskView & { durationMs?: number };

export type RunStatusDetail = Omit<RunDetail, "tasks"> & {
  durationMs: number;
  tasks: TaskStatusDetail[];
};

export interface RunListResponse {
  runs: RunSummary[];
  nextCursor?: string;
}
