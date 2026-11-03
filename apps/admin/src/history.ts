import { DeliverPolicy, jetstream, jetstreamManager, type JetStreamClient, type JetStreamManager, type JsMsg } from "@nats-io/jetstream";
import { connect, type NatsConnection } from "@nats-io/transport-node";
import { HISTORY_STREAM, type ExecutionEvent, type HistoryRecord } from "@tresle/tasks/internal";
import type { RunDetail, RunListResponse, RunStatus, RunSummary, TaskView, WorkflowView } from "./types";

interface MutableRun { runId: string; workflowId: string; isWorkflow: boolean; startedAt: string; finishedAt?: string; status: RunStatus; input?: unknown; parentNodeId?: string; tasks: Map<string, TaskView> }

class HistoryProjector {
  private connection?: NatsConnection;
  private client?: JetStreamClient;
  private manager?: JetStreamManager;
  private cursor = 0;
  private runs = new Map<string, MutableRun>();
  private refreshing?: Promise<void>;

  async list(limit = 100, cursor?: string): Promise<RunListResponse> {
    await this.refresh();
    const all = [...this.runs.values()]
      .filter((run) => run.isWorkflow)
      .sort((a, b) => b.startedAt.localeCompare(a.startedAt));
    const offset = cursor ? Number(Buffer.from(cursor, "base64url").toString("utf8")) || 0 : 0;
    const page = all.slice(offset, offset + limit).map(toSummary);
    const next = offset + page.length < all.length ? Buffer.from(String(offset + page.length)).toString("base64url") : undefined;
    return { runs: page, nextCursor: next };
  }

  async get(runId: string): Promise<RunDetail | undefined> {
    await this.refresh();
    const run = this.runs.get(runId);
    if (!run) return undefined;
    const tasks = [...run.tasks.values()].sort((a, b) => Number(a.nodeId.split(":").at(-1)) - Number(b.nodeId.split(":").at(-1)));
    return { ...toSummary(run), input: run.input, tasks, workflows: makeWorkflows(run, tasks) };
  }

  private async refresh(): Promise<void> {
    if (this.refreshing) return this.refreshing;
    this.refreshing = this.doRefresh().finally(() => { this.refreshing = undefined; });
    return this.refreshing;
  }

  private async doRefresh(): Promise<void> {
    if (!this.manager) {
      const options = { servers: process.env.NATS_URL ?? "nats://localhost:4222", user: process.env.NATS_USER, pass: process.env.NATS_PASSWORD, token: process.env.NATS_TOKEN };
      this.connection = await connect(options);
      this.client = jetstream(this.connection);
      this.manager = await jetstreamManager(this.connection);
    }
    const info = await this.manager.streams.info(HISTORY_STREAM);
    if (this.cursor && this.cursor < info.state.first_seq - 1) { this.cursor = 0; this.runs.clear(); }
    const start = this.cursor ? this.cursor + 1 : info.state.first_seq;
    if (start > info.state.last_seq) return;
    const consumer = await this.client!.consumers.get(HISTORY_STREAM, {
      deliver_policy: DeliverPolicy.StartSequence,
      opt_start_seq: start,
    });
    try {
      const messages = await consumer.fetch({
        max_messages: info.state.last_seq - start + 1,
        expires: 1_000,
      });
      for await (const message of messages) {
        this.apply(message);
        this.cursor = message.info.streamSequence;
      }
    } finally {
      await consumer.delete();
    }
  }

  private apply(message: Pick<JsMsg, "subject" | "json">): void {
    const parts = message.subject.split(".");
    const runId = parts[2];
    if (!runId) return;
    const value = message.json<ExecutionEvent | HistoryRecord>();
    if ("type" in value) return this.applyEvent(value);
    if (!value.node) return;
    const run = this.ensureRun(runId, value.node.workflowPath?.[0] ?? "task", value.at);
    const previous = run.tasks.get(value.node.nodeId);
    run.tasks.set(value.node.nodeId, {
      nodeId: value.node.nodeId, taskId: value.node.taskId, parentNodeId: value.node.parentNodeId,
      workflowPath: value.node.workflowPath ?? [], attempt: value.attempt,
      startedAt: previous?.startedAt, input: previous?.input, finishedAt: value.at,
      status: value.status, ...(value.status === "completed" ? { output: value.output } : { error: value.error }),
    });
  }

  private applyEvent(event: ExecutionEvent): void {
    if (event.type === "workflow_started") {
      const run = this.ensureRun(event.runId, event.workflowId, event.at);
      run.workflowId = event.workflowId; run.isWorkflow = true; run.startedAt = event.at; run.input = event.input; run.parentNodeId = event.parentNodeId;
      return;
    }
    if (event.type === "workflow_completed" || event.type === "workflow_failed") {
      const run = this.ensureRun(event.runId, event.workflowId, event.at);
      run.isWorkflow = true; run.status = event.type === "workflow_completed" ? "completed" : "failed"; run.finishedAt = event.at;
      return;
    }
    const run = this.ensureRun(event.runId, event.node.workflowPath?.[0] ?? "task", event.at);
    const old = run.tasks.get(event.node.nodeId);
    run.tasks.set(event.node.nodeId, {
      nodeId: event.node.nodeId, taskId: event.node.taskId, parentNodeId: event.node.parentNodeId,
      workflowPath: event.node.workflowPath ?? [], status: event.type === "task_retrying" ? "retrying" : "running",
      attempt: event.attempt, startedAt: event.type === "task_started" ? event.at : old?.startedAt,
      input: event.type === "task_started" ? event.input : old?.input,
    });
  }

  private ensureRun(runId: string, workflowId: string, at: string): MutableRun {
    let run = this.runs.get(runId);
    if (!run) { run = { runId, workflowId, isWorkflow: false, startedAt: at, status: "running", tasks: new Map() }; this.runs.set(runId, run); }
    return run;
  }
}

function toSummary(run: MutableRun): RunSummary {
  const tasks = [...run.tasks.values()];
  return { runId: run.runId, workflowId: run.workflowId, status: run.status, startedAt: run.startedAt, finishedAt: run.finishedAt, completed: tasks.filter(t => t.status === "completed").length, failed: tasks.filter(t => t.status === "failed").length, total: tasks.length };
}

function makeWorkflows(run: MutableRun, tasks: TaskView[]): WorkflowView[] {
  const paths = new Map<string, string[]>();
  paths.set(run.workflowId, [run.workflowId]);
  for (const task of tasks) for (let i = 0; i < task.workflowPath.length; i++) { const path = task.workflowPath.slice(0, i + 1); paths.set(path.join("/"), path); }
  return [...paths.values()].map((path) => {
    const laneTasks = tasks.filter((task) => task.workflowPath.join("/") === path.join("/"));
    const status: RunStatus = laneTasks.some((task) => task.status === "failed")
      ? "failed"
      : laneTasks.length > 0 && laneTasks.every((task) => task.status === "completed")
        ? "completed"
        : "running";
    return { id: path.at(-1)!, path, status, parentNodeId: path.length === 1 ? run.parentNodeId : undefined };
  });
}

export const history = new HistoryProjector();
