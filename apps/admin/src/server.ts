import runsPage from "../web/runs.html";
import runPage from "../web/run.html";
import { createApi } from "./api.ts";
import { Cache, refreshPeriodically } from "./cache.ts";
import { connectJetStream } from "./nats.ts";
import { loadRunList } from "./run-list.ts";

const RUN_LIST_REFRESH_MS = 10_000;

const js = await connectJetStream({
  servers: process.env.NATS_URL ?? "nats://localhost:4222",
  user: process.env.NATS_USER,
  pass: process.env.NATS_PASSWORD,
  token: process.env.NATS_TOKEN,
});

const runList = new Cache(() => loadRunList(js));
refreshPeriodically("run list", runList, RUN_LIST_REFRESH_MS);

const api = createApi({ js, runList });

const server = Bun.serve({
  port: Number(process.env.PORT ?? 3000),
  development: process.env.NODE_ENV !== "production",
  routes: {
    "/": Response.redirect("/web"),
    "/web": runsPage,
    "/web/:projectId/:runId": runPage,
    "/api/*": api.fetch,
  },
});

console.log(`admin listening on ${server.url}`);
