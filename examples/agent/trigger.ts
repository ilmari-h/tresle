import { createClient } from "@tresle/tasks";
import { briefingAgent } from "./agent.ts";

const client = await createClient({ servers: process.env.NATS_URL ?? "nats://localhost:4222" });
const { runId } = await client.trigger(briefingAgent, {
  observatory: "Cerro Ventana Array",
  target: "NGC 4993 outer halo",
  frameCount: 384,
  urgency: "critical",
});

console.log(`🚀 <client> Deep-space response queued: ${runId}`);
await client.close();
