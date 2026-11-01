import {
  JetStreamApiCodes,
  JetStreamApiError,
  jetstream,
  jetstreamManager,
  type ConsumerConfig,
} from "@nats-io/jetstream";
import type { NatsConnection } from "@nats-io/transport-node";
import {
  encodeJson,
  ensureStreams,
  appendExecutionEvent,
  makeHeaders,
  msgIds,
  readHistory,
  subjects,
  TASKS_STREAM,
  writeHistoryOnce,
  type ExecutionEvent,
  type HistoryKey,
  type HistoryRecord,
  type StepHeaders,
} from "@tresle/tasks/internal";

export class WorkerJetStream {
  private constructor(
    private readonly client: ReturnType<typeof jetstream>,
    private readonly manager: Awaited<ReturnType<typeof jetstreamManager>>,
  ) {}

  static async create(connection: NatsConnection): Promise<WorkerJetStream> {
    return new WorkerJetStream(
      jetstream(connection),
      await jetstreamManager(connection),
    );
  }

  ensureStreams(): Promise<void> {
    return ensureStreams(this.manager);
  }

  readHistory(
    runId: string,
    key: HistoryKey,
  ): Promise<HistoryRecord | undefined> {
    return readHistory(this.manager, runId, key);
  }

  writeHistoryOnce(runId: string, key: HistoryKey, record: HistoryRecord) {
    return writeHistoryOnce(this.client, this.manager, runId, key, record);
  }

  appendExecutionEvent(event: ExecutionEvent): Promise<void> {
    return appendExecutionEvent(this.client, event);
  }

  async publishTask(
    taskId: string,
    input: unknown,
    headers: StepHeaders,
  ): Promise<void> {
    await this.client.publish(subjects.task(taskId), encodeJson({ input }), {
      msgID: msgIds.step(headers.runId, headers.step),
      headers: makeHeaders(headers),
    });
  }

  async publishWorkflow(
    workflowId: string,
    input: unknown,
    headers: StepHeaders,
  ): Promise<void> {
    await this.client.publish(
      subjects.workflow(workflowId),
      encodeJson({ input }),
      {
        msgID: msgIds.workflow(headers.runId),
        headers: makeHeaders(headers),
      },
    );
  }

  getTaskMessage(sequence: number) {
    return this.manager.streams.getMessage(TASKS_STREAM, { seq: sequence });
  }

  deleteTaskMessage(sequence: number): Promise<boolean> {
    return this.manager.streams.deleteMessage(TASKS_STREAM, sequence, false);
  }

  getConsumer(stream: string, name: string) {
    return this.client.consumers.get(stream, name);
  }

  async upsertConsumer(
    stream: string,
    config: Partial<ConsumerConfig> & { durable_name: string },
  ): Promise<void> {
    try {
      await this.manager.consumers.info(stream, config.durable_name);
    } catch (err) {
      if (
        err instanceof JetStreamApiError &&
        err.code === JetStreamApiCodes.ConsumerNotFound
      ) {
        await this.manager.consumers.add(stream, config);
        return;
      }
      throw err;
    }
    await this.manager.consumers.update(stream, config.durable_name, config);
  }
}
