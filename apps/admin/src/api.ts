import { Hono } from "hono";
import type { Cache } from "./cache.ts";
import type { JetStream } from "./nats.ts";
import { getRun } from "./run-detail.ts";
import { getRunStatus } from "./run-status.ts";
import { pageOf } from "./run-list.ts";
import type { RunSummary } from "./types.ts";

const MAX_PAGE_SIZE = 100;

export interface ApiDeps {
  js: JetStream;
  /** All workflow runs, newest first. */
  runList: Cache<RunSummary[]>;
}

/**
 * Creates the HTTP API under `/api`.
 * `GET /api/runs` serves pages from the cached run list.
 * `GET /api/runs/:projectId/:runId` reads one run from JetStream for each request.
 * `GET /api/runs/:projectId/:runId/status` adds current duration metadata to the full run details.
 */
export function createApi({ js, runList }: ApiDeps): Hono {
  const api = new Hono().basePath("/api");

  api.get("/runs", async (c) => {
    const limit = Math.min(Number(c.req.query("limit")) || MAX_PAGE_SIZE, MAX_PAGE_SIZE);
    return c.json(pageOf(await runList.get(), limit, c.req.query("cursor")));
  });

  api.get("/runs/:projectId/:runId/status", async (c) => {
    const run = await getRunStatus(js, c.req.param("projectId"), c.req.param("runId"));
    return run ? c.json(run) : c.json({ error: "Run not found" }, 404);
  });

  api.get("/runs/:projectId/:runId", async (c) => {
    const run = await getRun(js, c.req.param("projectId"), c.req.param("runId"));
    return run ? c.json(run) : c.json({ error: "Run not found" }, 404);
  });

  api.onError((error, c) => c.json({ error: error.message }, 503));
  return api;
}
