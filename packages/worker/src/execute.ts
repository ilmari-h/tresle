import type { JsMsg } from "@nats-io/jetstream";
import type { AnyTask, AnyWorkflow, TaskContext } from "@trestle/tasks";
import {
  isNonRetryable,
  readHeaders,
  retryDelayMs,
  validateInput,
  type HistoryRecord,
  type StepHeaders,
  type TaskMessage,
} from "@trestle/tasks/internal";
import type { WorkerJetStream } from "./jetstream.ts";
import { prefixed, type Logger } from "./logger.ts";

export interface Env {
  jetstream: WorkerJetStream;
  logger: Logger;
  ackWaitMs: number;
  stopSignal: AbortSignal;
}

export async function executeTask(
  env: Env,
  task: AnyTask,
  msg: JsMsg,
): Promise<void> {
  const h = parseHeaders(env, msg);
  if (!h) return;
  const attempt = msg.info.deliveryCount;
  const log = prefixed(
    env.logger,
    `[${task.id} ${h.runId}#${h.step} attempt ${attempt}]`,
  );

  const existing = await env.jetstream.readHistory(h.runId, h.step);
  if (existing) {
    log.info(`already ${existing.status}, skipping`);
    if (existing.status === "completed")
      await enqueueNext(env, h, existing.output);
    await ack(msg, log);
    return;
  }

  // Heartbeat that says task is being worked on, always keep heartbeat below `ackWaitMs` i.e. the lease.
  const heartbeat = setInterval(
    () => msg.working(),
    Math.floor(env.ackWaitMs / 3),
  );

  // Build task context
  const timeout =
    task.timeoutMs === undefined
      ? undefined
      : AbortSignal.timeout(task.timeoutMs);
  const signal = timeout
    ? AbortSignal.any([env.stopSignal, timeout])
    : env.stopSignal;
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
    const parsed = await validateInput(task.id, task.input, input);
    const output = timeout
      ? await withTimeout(task.run(parsed, ctx), timeout)
      : await task.run(parsed, ctx);
    const { record, written } = await env.jetstream.writeHistoryOnce(
      h.runId,
      h.step,
      {
        status: "completed",
        output: output ?? null,
        attempt,
        at: new Date().toISOString(),
      },
    );
    if (!written)
      log.warn(
        `another attempt recorded "${record.status}" first, discarding this result`,
      );
    if (record.status === "completed") await enqueueNext(env, h, record.output);
    await ack(msg, log);
  } catch (err) {
    await handleFailure(env, task, h, msg, err, log);
  } finally {
    clearInterval(heartbeat);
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
    msg.nak(delay);
    return;
  }

  log.error(
    permanent
      ? "failed permanently:"
      : `failed on the last attempt (${attempt}):`,
    err,
  );
  let record: HistoryRecord;
  try {
    ({ record } = await env.jetstream.writeHistoryOnce(h.runId, h.step, {
      status: "failed",
      error: toErrorInfo(err),
      attempt,
      at: new Date().toISOString(),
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
  msg.term(record.error.message.slice(0, 200));
}

export async function executeWorkflow(
  env: Env,
  wf: AnyWorkflow,
  msg: JsMsg,
): Promise<void> {
  const h = parseHeaders(env, msg);
  if (!h) return;
  const log = prefixed(env.logger, `[workflow ${wf.id} ${h.runId}]`);
  const [first, ...rest] = wf.steps;

  // Publish first task of the workflow
  try {
    const { input } = msg.json<TaskMessage>();
    await env.jetstream.publishTask(first!.id, input, {
      runId: h.runId,
      step: 0,
      workflowId: wf.id,
      next: rest.map((t) => t.id),
    });
    log.info(`started, ${wf.steps.length} steps`);
    await ack(msg, log);
  } catch (err) {
    log.error("could not start, retrying:", err);
    msg.nak(1000);
  }
}

// TODO: triggering workflows from workflows?
async function enqueueNext(
  env: Env,
  h: StepHeaders,
  output: unknown,
): Promise<void> {
  const [nextId, ...rest] = h.next;
  if (!nextId) return;
  const step = h.step + 1;
  await env.jetstream.publishTask(nextId, output, {
    runId: h.runId,
    step,
    workflowId: h.workflowId,
    next: rest,
  });
}

function parseHeaders(env: Env, msg: JsMsg): StepHeaders | undefined {
  try {
    return readHeaders(msg.headers);
  } catch (err) {
    env.logger.error(`dropping message ${msg.subject} seq ${msg.seq}:`, err);
    msg.term("invalid trestle headers");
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
    const onAbort = () => reject(signal.reason);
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
