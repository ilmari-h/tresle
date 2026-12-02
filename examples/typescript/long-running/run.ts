import { createClient } from "@tresle/tasks";
import { Worker, type Registrable } from "@tresle/worker";
import {
  composeIdea,
  extractText,
  fetchPages,
  ideate,
  prepareScene,
  publishRender,
  rankSources,
  renderScene,
  searchWeb,
} from "./long-running.ts";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const adminUrl = process.env.ADMIN_URL ?? "http://localhost:3000";
const project = "examples";

const registrations: Registrable[] = [
  // Root workflow definition.
  { workflow: ideate },

  // scrape-sources tasks.
  { task: fetchPages },
  { task: extractText },

  // render-pipeline tasks.
  { task: prepareScene },
  { task: renderScene },
  { task: publishRender },

  // ideate tasks.
  { task: searchWeb },
  { task: rankSources },
  { task: composeIdea },
];
const running = await new Worker({}, [
  { project, connection: { servers }, tasks: registrations },
]).start();
const client = await createClient({ servers, project });

try {
  const { runId } = await client.trigger(ideate, { topic: "Neon city at night" });
  console.log(`run started: ${adminUrl}/web/${project}/${runId}`);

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
