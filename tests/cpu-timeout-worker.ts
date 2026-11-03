import { task } from "@tresle/tasks";
import { worker } from "@tresle/worker";
import { z } from "zod";

const [taskId, servers] = process.argv.slice(2);
const cpuTask = task({
  id: taskId!,
  input: z.object({}),
  timeoutMs: 1000,
  retry: { maxAttempts: 3 },
  run: () => {
    console.log("CPU-START");
    while (true) Math.imul(1234567, 7654321);
  },
});

await worker
  .withConfig({ servers, ackWaitMs: 500 })
  .register([cpuTask], { concurrency: 1 })
  .start();
console.log("CPU-READY");
