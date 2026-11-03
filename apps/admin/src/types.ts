export type RunStatus = "running" | "completed" | "failed";
export type TaskStatus = "waiting" | "running" | "retrying" | "completed" | "failed";

export interface TaskView {
  nodeId: string; taskId: string; parentNodeId?: string; workflowPath: string[]; status: TaskStatus;
  attempt: number; startedAt?: string; finishedAt?: string; input?: unknown; output?: unknown;
  error?: { name: string; message: string };
}
export interface WorkflowView { id: string; path: string[]; status: RunStatus; parentNodeId?: string }
export interface RunDetail {
  runId: string; workflowId: string; status: RunStatus; startedAt: string; finishedAt?: string;
  input?: unknown; tasks: TaskView[]; workflows: WorkflowView[];
}
export interface RunSummary {
  runId: string; workflowId: string; status: RunStatus; startedAt: string; finishedAt?: string;
  completed: number; failed: number; total: number;
}
export interface RunListResponse { runs: RunSummary[]; nextCursor?: string }
