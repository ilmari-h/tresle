import { Worker } from "@tresle/worker";
import { fetchOrder, fulfillOrder, reserveInventory, sendConfirmation } from "./basic.ts";

const running = await new Worker({}, [
  {
    project: "shop",
    connection: { servers: process.env.NATS_URL ?? "nats://localhost:4222" },
    tasks: [
      { workflow: fulfillOrder },
      { task: fetchOrder },
      { task: reserveInventory },
      { task: sendConfirmation },
    ],
  },
]).start();

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void running.stop().then(() => process.exit(0));
  });
}
