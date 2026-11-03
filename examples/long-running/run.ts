import { createClient } from "@tresle/tasks";
import { worker } from "@tresle/worker";
import { allTasks, ideate } from "./long-running.ts";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const adminUrl = process.env.ADMIN_URL ?? "http://localhost:3000";

const running = await worker
  .withConfig({ servers })
  .register([ideate, ...allTasks])
  .start();
const client = await createClient({ servers });

try {
  const { runId } = await client.trigger(ideate, { topic: "Neon city at night" });
  console.log(`run started: ${adminUrl}/web/${runId}`);

  // The last step writes its history record when the run ends.
  const lastStep = ideate.steps.length - 1;
  for (;;) {
    const record = await client.getHistory(runId, lastStep);
    if (record) {
      console.log(`run ${record.status}`);
      break;
    }
    await Bun.sleep(1_000);
  }
} finally {
  await client.close();
  await running.stop();
}
