import { Worker, type WorkerProject } from "@tresle/worker";
import {
  chargeCard,
  fulfilOrder,
  ingestWorkflow,
  reportPipeline,
  reportTasks,
  shopTasks,
} from "./tasks.ts";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const connection = { servers };
const projects: Record<string, WorkerProject> = {
  reports: {
    project: "reports",
    connection,
    tasks: [
      { workflow: reportPipeline },
      { workflow: ingestWorkflow },
      ...reportTasks.map((task) => ({ task, concurrency: 4 })),
    ],
  },
  shop: {
    project: "shop",
    connection,
    tasks: [{ workflow: fulfilOrder }, ...shopTasks.map((task) => ({ task, concurrency: 3 }))],
  },
  billing: { project: "billing", connection, tasks: [{ task: chargeCard, concurrency: 2 }] },
};

const names = (process.argv[2] ?? "reports,shop,billing").split(",");
const worker = await new Worker(
  {},
  names.map((name) => projects[name]!),
).start();
for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => void worker.stop().then(() => process.exit(0)));
}
