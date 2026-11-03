import type { JsMsg } from "@nats-io/jetstream";
import type { AnyTask, AnyWorkflow, TaskContext } from "@tresle/tasks";
import {
  isNonRetryable,
  readHeaders,
  retryDelayMs,
  validateInput,
  type HistoryRecord,
  type ExecutionEvent,
  type RunTaskNode,
  type StepHeaders,
  type TaskMessage,
} from "@tresle/tasks/internal";
import type { WorkerJetStream } from "./jetstream.ts";
import type { Heartbeats } from "./heartbeats.ts";
import { prefixed, type Logger } from "./logger.ts";

export interface Env {
  jetstream: WorkerJetStream;
  heartbeats: Heartbeats;
  logger: Logger;
  ackWaitMs: number;
  stopSignal: AbortSignal;
}

export async function executeTask(env: Env, task: AnyTask, msg: JsMsg): Promise<void> {
  const lease = await env.heartbeats.start(msg, task.timeoutMs);
  try {
    await executeTaskWithLease(env, task, msg);
  } finally {
    env.heartbeats.stop(lease);
  }
}

async function executeTaskWithLease(env: Env, task: AnyTask, msg: JsMsg): Promise<void> {
  const h = parseHeaders(env, msg);
  if (!h) return;
  const attempt = msg.info.deliveryCount;
  const log = prefixed(env.logger, `[${task.id} ${h.runId}#${h.step} attempt ${attempt}]`);

  const existing = await env.jetstream.readHistory(h.runId, h.step);
  if (existing) {
    log.info(`already ${existing.status}, skipping`);
    if (existing.status === "completed") await enqueueNext(env, h, existing.output);
    await ack(msg, log);
    return;
  }

  // Build task context
  const timeout = task.timeoutMs === undefined ? undefined : AbortSignal.timeout(task.timeoutMs);
  const signal = timeout ? AbortSignal.any([env.stopSignal, timeout]) : env.stopSignal;
  const ctx: TaskContext = {
    taskId: task.id,
    runId: h.runId,
    workflowId: h.workflowId,
    step: h.step,
    attempt,
    signal,
    ...log,
  };

  // Run task
  try {
    const { input } = msg.json<TaskMessage>();
    await appendTaskEvent(env, h.runId, h.node, attempt, "task_started", input);
    const parsed = await validateInput(task.id, task.input, input);
    const output = timeout
      ? await withTimeout(task.run(parsed, ctx), timeout)
      : await task.run(parsed, ctx);
    const { record, written } = await env.jetstream.writeHistoryOnce(h.runId, h.step, {
      status: "completed",
      output: output ?? null,
      attempt,
      at: new Date().toISOString(),
      node: h.node,
    });
    if (!written)
      log.warn(`another attempt recorded "${record.status}" first, discarding this result`);
    if (record.status === "completed") await enqueueNext(env, h, record.output);
    await ack(msg, log);
  } catch (err) {
    await handleFailure(env, task, h, msg, err, log);
  }
}

async function handleFailure(
  env: Env,
  task: AnyTask,
  h: StepHeaders,
  msg: JsMsg,
  err: unknown,
  log: Logger,
): Promise<void> {
  const attempt = msg.info.deliveryCount;
  const permanent = isNonRetryable(err);
  if (!permanent && attempt < task.retry.maxAttempts) {
    const delay = retryDelayMs(task.retry, attempt);
    log.warn(`failed, retrying in ${delay}ms:`, err);
    await appendTaskEvent(env, h.runId, h.node, attempt, "task_retrying");
    msg.nak(delay);
    return;
  }

  log.error(permanent ? "failed permanently:" : `failed on the last attempt (${attempt}):`, err);
  let record: HistoryRecord;
  try {
    ({ record } = await env.jetstream.writeHistoryOnce(h.runId, h.step, {
      status: "failed",
      error: toErrorInfo(err),
      attempt,
      at: new Date().toISOString(),
      node: h.node,
    }));
  } catch (writeErr) {
    // No ack and no term: the lease expires, and the reaper records the failure after max_deliver.
    log.error("could not record the failure:", writeErr);
    return;
  }

  // Another attempt can complete while this attempt handles its failure.
  if (record.status === "completed") {
    await enqueueNext(env, h, record.output);
    await ack(msg, log);
    return;
  }
  if (h.workflowId)
    await appendWorkflowTerminal(env, h.runId, h.workflowId, "workflow_failed", h.node?.nodeId);
  msg.term(record.error.message.slice(0, 200));
}

export async function executeWorkflow(env: Env, wf: AnyWorkflow, msg: JsMsg): Promise<void> {
  const h = parseHeaders(env, msg);
  if (!h) return;
  const log = prefixed(env.logger, `[workflow ${wf.id} ${h.runId}]`);
  const tasks = makeTaskNodes(h.runId, wf);

  // Publish first task of the workflow
  try {
    const { input } = msg.json<TaskMessage>();
    await env.jetstream.appendExecutionEvent({
      eventId: `${h.runId}:${wf.id}:workflow_started`,
      type: "workflow_started",
      runId: h.runId,
      workflowId: wf.id,
      workflowPath: [wf.id],
      input,
      at: new Date().toISOString(),
    });
    const [first, ...rest] = tasks;
    if (!first) throw new Error(`workflow "${wf.id}" has no tasks`);
    await env.jetstream.publishTask(first.taskId, input, {
      runId: h.runId,
      step: 0,
      workflowId: wf.id,
      node: first,
      next: rest,
    });
    log.info(`started, ${wf.steps.length} steps`);
    await ack(msg, log);
  } catch (err) {
    log.error("could not start, retrying:", err);
    msg.nak(1000);
  }
}

async function enqueueNext(env: Env, h: StepHeaders, output: unknown): Promise<void> {
  const [nextNode, ...rest] = h.next;
  if (!nextNode) {
    if (h.workflowId)
      await appendWorkflowTerminal(env, h.runId, h.workflowId, "workflow_completed");
    return;
  }
  await env.jetstream.publishTask(nextNode.taskId, output, {
    runId: h.runId,
    step: nextNode.step,
    workflowId: h.workflowId,
    node: nextNode,
    next: rest,
  });
}

function makeTaskNodes(runId: string, wf: AnyWorkflow): RunTaskNode[] {
  return wf.tasks.map(({ task, workflowPath }, step) => {
    const parentWorkflowId = workflowPath.at(-1);
    return {
      nodeId: `${runId}:${step}`,
      step,
      taskId: task.id,
      parentWorkflowId,
      workflowPath: [...workflowPath],
      parentNodeId: step > 0 ? `${runId}:${step - 1}` : undefined,
    };
  });
}

async function appendTaskEvent(
  env: Env,
  runId: string,
  node: RunTaskNode | undefined,
  attempt: number,
  type: "task_started" | "task_retrying",
  input?: unknown,
): Promise<void> {
  if (!node) return;
  const event: ExecutionEvent =
    type === "task_started"
      ? {
          eventId: `${node.nodeId}:${attempt}:${type}`,
          type,
          runId,
          node,
          attempt,
          input,
          at: new Date().toISOString(),
        }
      : {
          eventId: `${node.nodeId}:${attempt}:${type}`,
          type,
          runId,
          node,
          attempt,
          at: new Date().toISOString(),
        };
  await env.jetstream.appendExecutionEvent(event);
}

async function appendWorkflowTerminal(
  env: Env,
  runId: string,
  workflowId: string,
  type: "workflow_completed" | "workflow_failed",
  failedNodeId?: string,
): Promise<void> {
  const base = {
    eventId: `${runId}:${workflowId}:${type}`,
    type,
    runId,
    workflowId,
    at: new Date().toISOString(),
  };
  await env.jetstream.appendExecutionEvent(
    type === "workflow_failed" ? { ...base, type, failedNodeId } : { ...base, type },
  );
}

function parseHeaders(env: Env, msg: JsMsg): StepHeaders | undefined {
  try {
    return readHeaders(msg.headers);
  } catch (err) {
    env.logger.error(`dropping message ${msg.subject} seq ${msg.seq}:`, err);
    msg.term("invalid tresle headers");
    return undefined;
  }
}

async function ack(msg: JsMsg, log: Logger): Promise<void> {
  try {
    await msg.ackAck();
  } catch (err) {
    log.warn("ack not confirmed, the message can be delivered again:", err);
  }
}

function withTimeout<T>(work: T | Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    // AbortSignal.timeout() gives a DOMException, which is an Error.
    const onAbort = () => reject(signal.reason as Error);
    if (signal.aborted) return onAbort();
    signal.addEventListener("abort", onAbort, { once: true });
    Promise.resolve(work)
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", onAbort));
  });
}

function toErrorInfo(err: unknown): { name: string; message: string } {
  if (err instanceof Error) return { name: err.name, message: err.message };
  return { name: "Error", message: String(err) };
}
