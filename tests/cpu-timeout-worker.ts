import { task } from "@tresle/tasks";
import { unsafeSkipCheckIn } from "@tresle/worker/internal";
import { Worker } from "@tresle/worker";
import { z } from "zod";

const [project, taskId, servers] = process.argv.slice(2);
const cpuTask = task({
  id: taskId!,
  version: 1,
  input: z.object({}),
  timeoutMs: 1000,
  retry: { maxAttempts: 3 },
  run: () => {
    console.log("CPU-START");
    while (true) Math.imul(1234567, 7654321);
  },
});

await unsafeSkipCheckIn(
  new Worker({ ackWaitMs: 500 }, [
    { project: project!, connection: { servers }, tasks: [{ task: cpuTask, concurrency: 1 }] },
  ]),
).start();
console.log("CPU-READY");
