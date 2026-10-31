import { createClient } from "@trestle/tasks";
import { ourWorkflow } from "./myworkflow.ts";

const client = await createClient({ servers: process.env.NATS_URL ?? "nats://localhost:4222" });
const { runId } = await client.trigger(ourWorkflow, { a: 1, b: 2 });
console.log(`triggered ${ourWorkflow.id}, run ${runId}`);
await client.close();
