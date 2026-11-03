import { worker } from "@tresle/worker";
import { agentTasks, briefingAgent } from "./agent.ts";

const running = await worker
  .withConfig({ servers: process.env.NATS_URL ?? "nats://localhost:4222" })
  .register([briefingAgent, ...agentTasks])
  .start();

console.log("🛰️ <system> Deep-space response orchestration is ready.");

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    void running.stop().then(() => process.exit(0));
  });
}
