import { worker } from "@trestle/worker";
import { logResult, ourWorkflow, sum } from "./myworkflow.ts";

const running = await worker
  .withConfig({ servers: process.env.NATS_URL ?? "nats://localhost:4222" })
  .register([ourWorkflow, sum, logResult])
  .start();

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, async () => {
    await running.stop();
    process.exit(0);
  });
}
