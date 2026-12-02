import { createClient } from "@tresle/tasks";
import { fulfillOrder } from "./basic.ts";

const client = await createClient({
  project: "shop",
  servers: process.env.NATS_URL ?? "nats://localhost:4222",
});
const { runId } = await client.trigger(fulfillOrder, { orderId: "order-1042" });
console.log(`triggered ${fulfillOrder.id}, run ${runId}`);
await client.close();
