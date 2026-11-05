import { Worker } from "@tresle/worker";
import { logResult, ourWorkflow, sum } from "./basic.ts";

const running = await new Worker({ servers: process.env.NATS_URL ?? "nats://localhost:4222" }, [
  { workflow: ourWorkflow },
  { task: sum },
  { task: logResult },
]).start();

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void running.stop().then(() => process.exit(0));
  });
}
