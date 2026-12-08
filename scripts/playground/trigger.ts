import { createClient } from "@tresle/tasks";
import {
  chargeCard,
  flakyUpload,
  fulfilOrder,
  nightlyExport,
  reportPipeline,
  sendEmail,
} from "./tasks.ts";

const servers = process.env.NATS_URL ?? "nats://localhost:4222";
const minutes = Number(process.env.PLAYGROUND_MINUTES ?? 6);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const reports = await createClient({ servers, project: "reports" });
const shop = await createClient({ servers, project: "shop" });
const billing = await createClient({ servers, project: "billing" });

const end = Date.now() + minutes * 60_000;
let round = 0;
while (Date.now() < end) {
  round += 1;
  const id = String(round).padStart(3, "0");
  const started = [
    ["reports", (await reports.trigger(reportPipeline, {})).runId],
    ["shop", (await shop.trigger(fulfilOrder, { orderId: `order-${id}` })).runId],
    ["billing", (await billing.trigger(chargeCard, { cents: 1000 + round })).runId],
    // Single tasks, with no workflow.
    ["reports", (await reports.trigger(flakyUpload, { stages: [] })).runId],
    ["shop", (await shop.trigger(sendEmail, { to: `customer-${id}` })).runId],
  ];
  if (round % 3 === 1) {
    started.push(["reports", (await reports.trigger(nightlyExport, {})).runId]);
  }
  console.log(`round ${id}: ${started.map(([project, run]) => `${project}/${run}`).join("  ")}`);
  await sleep(20_000);
}
console.log("triggers done");
await Promise.all([reports.close(), shop.close(), billing.close()]);
