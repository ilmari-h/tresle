// Worker in its own process. On its first `double` executions it blocks the event loop past the
// lease, so the server delivers the message to another worker, and then it writes its result late.
// Usage: bun run tests/stress-zombie.ts <prefix> <servers> <ackWaitMs> <zombies>
import { worker } from "@tresle/worker";
import { makeTasks, newStats, roll } from "./stress-tasks.ts";

const [prefix, servers, ackWaitArg, zombiesArg] = process.argv.slice(2);
const ackWaitMs = Number(ackWaitArg);
let left = Number(zombiesArg);
let blocking = 0;
const stats = newStats();

const t = makeTasks(prefix!, "zombie", stats, {
  beforeRun: (taskId, runId) => {
    if (!taskId.endsWith("-double") || left === 0) return;
    // Only runs that would succeed on this attempt, so the late write is a "completed" record.
    if (roll(runId + "poison") < 10 || roll(runId + "flaky-double") < 20) return;
    left--;
    blocking++;
    console.log(`ZOMBIE-START ${runId}`);
    Bun.sleepSync(ackWaitMs + 1500);
    blocking--;
  },
});

const log = (m: string) => console.log(`ZOMBIE-LOG ${m}`);
const w = await worker
  .withConfig({ servers, ackWaitMs, logger: { info: log, warn: log, error: log }, name: "zombie" })
  .register([t.double], { concurrency: 1 })
  .start();
console.log("ZOMBIE-READY");

const deadline = Date.now() + 60_000;
while (Date.now() < deadline && (left > 0 || blocking > 0 || stats.inFlight.get(`zombie:${prefix}-double`))) {
  await Bun.sleep(50);
}
// stop() waits for in-flight handlers, so the late history writes are done before the exit.
await w.stop();
console.log(left > 0 ? "ZOMBIE-TIMEOUT" : "ZOMBIE-DONE");
