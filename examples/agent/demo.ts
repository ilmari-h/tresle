import { createClient } from "@tresle/tasks";
import { worker, type Logger } from "@tresle/worker";
import { agentTasks, briefingAgent } from "./agent.ts";

let markComplete: () => void;
const completed = new Promise<void>((resolve) => {
  markComplete = resolve;
});

const logger: Logger = {
  info: (message, ...args) => {
    console.log(message, ...args);
    if (message.includes("🤖 <publisher>")) markComplete();
  },
  warn: console.warn,
  error: console.error,
};

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const running = await worker.withConfig({ servers, logger }).register([briefingAgent, ...agentTasks]).start();
const client = await createClient({ servers });

try {
  const { runId } = await client.trigger(briefingAgent, {
    topic: "How small teams can use durable AI agents",
    audience: "engineering leaders",
  });
  console.log(`🤖 <client> Briefing run queued: ${runId}`);
  await completed;
} finally {
  await client.close();
  await running.stop();
}
