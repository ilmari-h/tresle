import { worker } from "@tresle/worker";
import { logResult, ourWorkflow, sum } from "./basic.ts";

const running = await worker
  .withConfig({ servers: process.env.NATS_URL ?? "nats://localhost:4222" })
  .register([ourWorkflow, sum, logResult])
  .start();

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void running.stop().then(() => process.exit(0));
  });
}
