import type { Client, Triggerable, TriggerResult } from "./client.ts";
import {
  assertValidProjectId,
  assertValidRunId,
  type HistoryKey,
  type HistoryRecord,
} from "./internal.ts";
import { assertValidId, idempotencyKey, validateInput } from "./task.ts";

export interface ApiConnection {
  /** The server base URL, for example `http://127.0.0.1:3000`. */
  url: string;
  /** A project token from `POST /api/tokens`. */
  token: string;
}

type RunTarget =
  { task: { id: string; version: number } } | { workflow: { id: string; version: string } };

export function createApiClient({ url, token }: ApiConnection): Client {
  const project = projectFromToken(token);
  const base = url.replace(/\/+$/, "");
  const runs = `${base}/api/runs`;
  const headers = { authorization: `Bearer ${token}`, "content-type": "application/json" };

  const request = (method: "GET" | "POST", target: string, body?: unknown) =>
    fetch(target, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });

  const postRun = async (
    target: RunTarget,
    input: unknown,
    idempotency?: { key: string; ttlMs: number },
  ): Promise<TriggerResult> => {
    const res = await request("POST", runs, {
      ...target,
      input: input ?? null,
      ...(idempotency && { idempotency }),
    });
    if (!res.ok) throw await apiError("POST", runs, res);
    const { runId, enqueued } = (await res.json()) as TriggerResult;
    return { runId, enqueued };
  };

  return {
    project,
    trigger: async (target: Triggerable, input: unknown) => {
      const first = target.kind === "task" ? target : target.steps[0];
      if (!first) throw new Error(`workflow "${target.id}" has no steps`);
      await validateInput(first.id, first.input, input);
      const idempotency = target.idempotency && {
        key: idempotencyKey(target.id, target.idempotency, input),
        ttlMs: target.idempotency.ttl,
      };
      const runTarget: RunTarget =
        target.kind === "task"
          ? { task: { id: target.id, version: target.version } }
          : { workflow: { id: target.id, version: target.version } };
      return postRun(runTarget, input, idempotency);
    },
    triggerTask: (id, version, input) => {
      assertValidId("task id", id);
      return postRun({ task: { id, version } }, input);
    },
    triggerWorkflow: (workflowId, version, input) => {
      assertValidId("workflow id", workflowId);
      return postRun({ workflow: { id: workflowId, version } }, input);
    },
    getHistory: async (runId: string, step: HistoryKey) => {
      assertValidRunId(runId);
      const target = `${runs}/${encodeURIComponent(runId)}/steps/${step}`;
      const res = await request("GET", target);
      if (res.status === 404) return undefined;
      if (!res.ok) throw await apiError("GET", target, res);
      return (await res.json()) as HistoryRecord;
    },
    close: async () => {},
  };
}

/** Reads the JWT payload without a signature check. The server checks the signature. */
function projectFromToken(token: string): string {
  const payload = token.split(".")[1];
  let claims: unknown;
  try {
    if (!payload) throw new Error("the token has no payload segment");
    const b64 = payload.replace(/-/g, "+").replace(/_/g, "/");
    const bytes = Uint8Array.from(atob(b64.padEnd(Math.ceil(b64.length / 4) * 4, "=")), (c) =>
      c.charCodeAt(0),
    );
    claims = JSON.parse(new TextDecoder().decode(bytes));
  } catch (error) {
    const reason = error instanceof Error ? error.message : String(error);
    throw new Error(`api.token is not a valid JWT: ${reason}`, { cause: error });
  }
  const { role, project } = (claims ?? {}) as { role?: unknown; project?: unknown };
  if (role !== "project") {
    throw new Error(`api.token must be a project token, got role ${JSON.stringify(role)}`);
  }
  if (typeof project !== "string") {
    throw new Error(`api.token has no "project" claim`);
  }
  assertValidProjectId(project);
  return project;
}

async function apiError(method: string, target: string, res: Response): Promise<Error> {
  const text = await res.text().catch(() => "");
  let message = text;
  try {
    const body = JSON.parse(text) as { error?: unknown };
    if (typeof body.error === "string") message = body.error;
  } catch {
    // A body that is not JSON stays as raw text.
  }
  return new Error(`${method} ${target}: ${res.status} ${message}`.trimEnd());
}
