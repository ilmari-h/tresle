export interface TaskContext {
  readonly projectId: string;
  readonly taskId: string;
  readonly runId: string;
  readonly workflowId: string | undefined;
  /** Index of this task in its workflow chain. 0 for a task triggered on its own. */
  readonly step: number;
  /** Starts at 1. */
  readonly attempt: number;
  /** Aborts when the worker stops or the task times out. */
  readonly signal: AbortSignal;
  info(message: string, ...args: unknown[]): void;
  warn(message: string, ...args: unknown[]): void;
  error(message: string, ...args: unknown[]): void;
}
