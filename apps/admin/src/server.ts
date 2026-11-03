import runsPage from "../web/runs.html";
import runPage from "../web/run.html";
import { api } from "./api.ts";

const server = Bun.serve({
  port: Number(process.env.PORT ?? 3000),
  development: process.env.NODE_ENV !== "production",
  routes: {
    "/": Response.redirect("/web"),
    "/web": runsPage,
    "/web/:runId": runPage,
    "/api/*": api.fetch,
  },
});

console.log(`admin listening on ${server.url}`);
