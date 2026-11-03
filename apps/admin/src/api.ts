import { Hono } from "hono";
import { history } from "./history.ts";

export const api = new Hono().basePath("/api");

api.get("/runs", async (c) => {
  const limit = Math.min(Number(c.req.query("limit")) || 100, 100);
  return c.json(await history.list(limit, c.req.query("cursor")));
});

api.get("/runs/:runId", async (c) => {
  const run = await history.get(c.req.param("runId"));
  return run ? c.json(run) : c.json({ error: "Run not found" }, 404);
});

api.onError((error, c) => c.json({ error: error.message }, 503));
