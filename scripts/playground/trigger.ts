import { createClient } from "@tresle/tasks";
import { chargeCard, fulfilOrder, reportPipeline } from "./tasks.ts";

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
    ["reports", (await reports.trigger(reportPipeline, {}, { runId: `report-${id}` })).runId],
    ["shop", (await shop.trigger(fulfilOrder, {}, { runId: `order-${id}` })).runId],
    [
      "billing",
      (await billing.trigger(chargeCard, { cents: 1000 + round }, { runId: `charge-${id}` })).runId,
    ],
  ];
  console.log(`round ${id}: ${started.map(([project, run]) => `${project}/${run}`).join("  ")}`);
  await sleep(20_000);
}
console.log("triggers done");
await Promise.all([reports.close(), shop.close(), billing.close()]);
