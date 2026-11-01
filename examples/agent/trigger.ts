import { createClient } from "@tresle/tasks";
import { briefingAgent } from "./agent.ts";

const client = await createClient({ servers: process.env.NATS_URL ?? "nats://localhost:4222" });
const { runId } = await client.trigger(briefingAgent, {
  topic: "How small teams can use durable AI agents",
  audience: "engineering leaders",
});

console.log(`🤖 <client> Briefing run queued: ${runId}`);
await client.close();
