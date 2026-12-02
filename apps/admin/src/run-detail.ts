import {
  assertValidProjectId,
  assertValidRunId,
  HISTORY_STREAM,
  readResult,
  type ExecutionEvent,
  type HistoryRecord,
  type RunTaskNode,
} from "@tresle/tasks/internal";
import { readHistory, type HistoryMessage, type JetStream } from "./nats.ts";
import type { RunDetail, RunStatus, TaskView, WorkflowView } from "./types.ts";

interface RunMessage {
  runId: string;
  value: ExecutionEvent | HistoryRecord;
}

/**
 * Reads all history messages of one run from the stream and returns the run with its tasks.
 * Returns undefined if an ID is not valid or the stream has no message for the run.
 */
export async function getRun(
  js: JetStream,
  projectId: string,
  runId: string,
): Promise<RunDetail | undefined> {
  // The IDs go into a subject filter, so "." "*" and ">" must not get through.
  try {
    assertValidProjectId(projectId);
    assertValidRunId(runId);
  } catch {
    return undefined;
  }
  const filter = `tresle.history.${projectId}.${runId}.>`;
  const { state } = await js.manager.streams.info(HISTORY_STREAM, { subjects_filter: filter });
  const count = Object.values(state.subjects ?? {}).reduce((sum, n) => sum + n, 0);

  const messages: HistoryMessage[] = [];
  for await (const message of readHistory(js.client, count, filter)) messages.push(message);
  const resolved: RunMessage[] = await Promise.all(
    messages.map(async (message) => {
      if ("type" in message.value) return { runId: message.runId, value: message.value };
      if (!message.executionId) throw new Error("this receipt has no execution ID");
      const result = await readResult(js.manager, {
        projectId: message.projectId,
        runId: message.runId,
        executionId: message.executionId,
      });
      if (!result) throw new Error("this receipt has no result");
      return { runId: message.runId, value: result };
    }),
  );
  return resolved.length > 0 ? buildRunDetail(projectId, runId, resolved) : undefined;
}

/** Builds the run, its tasks, and its workflows from the messages of one run, oldest first. */
export function buildRunDetail(
  projectId: string,
  runId: string,
  messages: RunMessage[],
): RunDetail {
  const tasks = tasksOf(messages);
  const events = messages.map(({ value }) => value).filter((value) => "type" in value);
  const started = events.find((event) => event.type === "workflow_started");
  const ended = events.find(
    (event) => event.type === "workflow_completed" || event.type === "workflow_failed",
  );

  // A task triggered on its own has no workflow_started event.
  const standaloneTask = started ? undefined : tasks[0];
  const workflowId = started?.workflowId ?? standaloneTask?.taskId ?? "task";
  const status = runStatus(ended, standaloneTask);
  return {
    projectId,
    runId,
    workflowId,
    status,
    startedAt: started?.at ?? messages[0]!.value.at,
    finishedAt: ended?.at ?? (status === "running" ? undefined : standaloneTask?.finishedAt),
    input: started?.input,
    completed: tasks.filter((task) => task.status === "completed").length,
    failed: tasks.filter((task) => task.status === "failed").length,
    total: tasks.length,
    tasks,
    workflows: workflowsOf(workflowId, started?.parentNodeId, tasks),
  };
}

function runStatus(
  ended: Extract<ExecutionEvent, { type: "workflow_completed" | "workflow_failed" }> | undefined,
  standaloneTask: TaskView | undefined,
): RunStatus {
  if (ended) return ended.type === "workflow_completed" ? "completed" : "failed";
  if (standaloneTask?.status === "completed" || standaloneTask?.status === "failed") {
    return standaloneTask.status;
  }
  return "running";
}

/** Returns the current state of each task in the run, in step order. */
function tasksOf(messages: RunMessage[]): TaskView[] {
  const tasks = new Map<string, TaskView>();
  for (const { value } of messages) {
    if (!("type" in value)) {
      if (value.node) {
        tasks.set(
          value.node.nodeId,
          taskAfterResult(value, value.node, tasks.get(value.node.nodeId)),
        );
      }
    } else if (value.type === "task_started" || value.type === "task_retrying") {
      tasks.set(value.node.nodeId, taskAfterEvent(value, tasks.get(value.node.nodeId)));
    }
  }
  return [...tasks.values()].sort((a, b) => stepOf(a) - stepOf(b));
}

/** Returns the task after its final result: completed with an output, or failed with an error. */
function taskAfterResult(
  result: HistoryRecord,
  node: RunTaskNode,
  previous: TaskView | undefined,
): TaskView {
  return {
    ...taskFields(node),
    status: result.status,
    attempt: result.attempt,
    startedAt: previous?.startedAt,
    finishedAt: result.at,
    input: "input" in result ? result.input : previous?.input,
    ...(result.status === "completed" ? { output: result.output } : { error: result.error }),
  };
}

/** Returns the task after a start event (running) or a retry event (retrying). */
function taskAfterEvent(
  event: Extract<ExecutionEvent, { type: "task_started" | "task_retrying" }>,
  previous: TaskView | undefined,
): TaskView {
  const started = event.type === "task_started";
  return {
    ...taskFields(event.node),
    status: started ? "running" : "retrying",
    attempt: event.attempt,
    startedAt: started ? event.at : previous?.startedAt,
    input: started ? event.input : previous?.input,
  };
}

/** Copies the fields that name a task and its place in the graph from a node. */
function taskFields(
  node: RunTaskNode,
): Pick<TaskView, "nodeId" | "taskId" | "parentNodeId" | "workflowPath"> {
  return {
    nodeId: node.nodeId,
    taskId: node.taskId,
    parentNodeId: node.parentNodeId,
    workflowPath: node.workflowPath ?? [],
  };
}

/** Returns the step number of a task. A node ID has the form `<runId>:<step>`. */
function stepOf(task: TaskView): number {
  return Number(task.nodeId.split(":").at(-1));
}

/**
 * Returns one entry for each workflow in the run, nested workflows included.
 * The status of a workflow comes from the tasks directly in it.
 */
function workflowsOf(
  rootWorkflowId: string,
  parentNodeId: string | undefined,
  tasks: TaskView[],
): WorkflowView[] {
  const paths = new Map<string, string[]>([[rootWorkflowId, [rootWorkflowId]]]);
  for (const task of tasks) {
    for (let depth = 1; depth <= task.workflowPath.length; depth++) {
      const path = task.workflowPath.slice(0, depth);
      paths.set(path.join("/"), path);
    }
  }

  return [...paths.values()].map((path) => {
    const key = path.join("/");
    const ownTasks = tasks.filter((task) => task.workflowPath.join("/") === key);
    return {
      id: path.at(-1)!,
      path,
      status: statusOf(ownTasks),
      parentNodeId: path.length === 1 ? parentNodeId : undefined,
    };
  });
}

/** Failed if any task failed, completed if all tasks completed, else running. */
function statusOf(tasks: TaskView[]): RunStatus {
  if (tasks.some((task) => task.status === "failed")) return "failed";
  if (tasks.length > 0 && tasks.every((task) => task.status === "completed")) return "completed";
  return "running";
}
