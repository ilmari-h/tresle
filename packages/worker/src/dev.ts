// The worker that `tresle dev` starts. It reads one JSON line from stdin, and it stops when stdin
// closes. Each status line on stdout starts with STATUS_PREFIX, which apps/cli reads.
import type { AnyTask, AnyWorkflow } from "@tresle/tasks";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { Worker, type Registrable, type RunningWorker } from "./worker.ts";

const STATUS_PREFIX = "@tresle-dev ";

interface DevConfig {
  project: string;
  servers: string[];
  /** Absolute paths. */
  files: string[];
}

function isTask(value: any): value is AnyTask {
  return value?.kind === "task" && typeof value.id === "string" && typeof value.run === "function";
}

function isWorkflow(value: any): value is AnyWorkflow {
  return value?.kind === "workflow" && typeof value.id === "string" && Array.isArray(value.tasks);
}

/** The exported tasks and workflows of `files`. The same object from two files counts once. */
export async function findRegistrations(files: readonly string[]): Promise<Registrable[]> {
  const sources = new Map<AnyTask | AnyWorkflow, string>();
  const owners = new Map<string, string>();
  const add = (value: unknown, file: string): void => {
    if (!isTask(value) && !isWorkflow(value)) return;
    if (sources.has(value)) return;
    const key = `${value.kind} "${value.id}"`;
    const owner = owners.get(key);
    if (owner) throw new Error(`${key} is defined two times: in ${owner} and in ${file}`);
    owners.set(key, file);
    sources.set(value, file);
  };
  for (const file of files) {
    const module = (await import(pathToFileURL(file).href)) as Record<string, unknown>;
    for (const value of Object.values(module)) add(value, file);
    // A CommonJS module can have all its exports only on `default`.
    const fallback = module.default;
    if (fallback && typeof fallback === "object" && !("kind" in fallback)) {
      for (const value of Object.values(fallback)) add(value, file);
    }
  }
  return [...sources.keys()].map((item) =>
    item.kind === "task" ? { task: item } : { workflow: item },
  );
}

function report(status: object): void {
  process.stdout.write(`${STATUS_PREFIX}${JSON.stringify(status)}\n`);
}

export async function main(): Promise<void> {
  const lines = createInterface({ input: process.stdin });
  const closed = once(lines, "close");
  const [line] = (await once(lines, "line")) as [string];
  const { project, servers, files } = JSON.parse(line) as DevConfig;

  let running: RunningWorker | undefined;
  let stopping = false;
  const stop = async (): Promise<void> => {
    if (stopping) return;
    stopping = true;
    await running?.stop();
    process.exit(0);
  };
  process.on("SIGTERM", () => void stop());
  void closed.then(stop);

  try {
    const tasks = await findRegistrations(files);
    if (tasks.length === 0) throw new Error("the task files export no task and no workflow");
    running = await new Worker({}, [{ project, tasks, connection: { servers } }]).start();
    report({
      ready: {
        tasks: tasks.filter((item) => item.task).length,
        workflows: tasks.filter((item) => item.workflow).length,
      },
    });
  } catch (error) {
    console.error(error);
    report({ failed: error instanceof Error ? error.message : String(error) });
    process.exit(1);
  }
}
