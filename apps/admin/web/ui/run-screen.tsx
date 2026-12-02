import { useEffect, useState } from "react";
import type { RunDetail, TaskView } from "../../src/types.ts";
import { FlowChart } from "./flow-chart.tsx";
import { Status, duration } from "./status.tsx";

export function RunScreen({ projectId, runId }: { projectId: string; runId: string }) {
  const [run, setRun] = useState<RunDetail | null>();
  const [selected, setSelected] = useState<TaskView>();
  const [, tick] = useState(0);
  useEffect(() => {
    async function refresh() {
      const r = await fetch(
        `/api/runs/${encodeURIComponent(projectId)}/${encodeURIComponent(runId)}`,
        { cache: "no-store" },
      );
      if (r.status === 404) setRun((old) => old ?? null);
      if (r.ok) {
        const next: RunDetail = await r.json();
        setRun(next);
        setSelected((old) => (old ? next.tasks.find((t) => t.nodeId === old.nodeId) : undefined));
      }
    }
    void refresh();
    const poll = setInterval(() => void refresh(), 2000);
    const clock = setInterval(() => tick((x) => x + 1), 1000);
    return () => {
      clearInterval(poll);
      clearInterval(clock);
    };
  }, [projectId, runId]);
  useEffect(() => {
    const key = (e: KeyboardEvent) => {
      if (e.key === "Escape") setSelected(undefined);
    };
    addEventListener("keydown", key);
    return () => removeEventListener("keydown", key);
  }, []);
  if (run === undefined) return null;
  if (run === null) {
    return (
      <main className="flex h-screen flex-col items-center justify-center gap-3 text-sm text-[var(--muted)]">
        Run not found.
        <a href="/web" className="hover:text-[var(--text)]">
          ← Back to runs
        </a>
      </main>
    );
  }
  return (
    <main className="flex h-screen min-h-[620px] flex-col">
      <header className="flex h-16 shrink-0 items-center gap-4 border-b border-[var(--line)] px-4">
        <a href="/web" className="text-lg text-[var(--muted)] hover:text-[var(--text)]">
          ←
        </a>
        <div className="min-w-0 flex-1">
          <div className="truncate text-sm font-semibold">{run.workflowId}</div>
          <div className="mono truncate text-[11px] text-[var(--muted)]">
            {run.projectId} / {run.runId}
          </div>
        </div>
        <Status value={run.status} />
        <span className="mono text-xs">{duration(run.startedAt, run.finishedAt)}</span>
      </header>
      <div className="flex min-h-0 flex-1">
        <FlowChart run={run} onSelect={setSelected} />
        {selected && (
          <aside className="absolute inset-y-16 right-0 z-20 w-full max-w-[360px] overflow-auto border-l border-[var(--line)] bg-[#151515] p-4 shadow-2xl lg:relative lg:inset-auto lg:z-auto lg:shadow-none">
            <button
              onClick={() => setSelected(undefined)}
              className="float-right text-lg text-[var(--muted)]"
            >
              ×
            </button>
            <h2 className="pr-8 font-semibold">{selected.taskId}</h2>
            <div className="mt-2">
              <Status value={selected.status} />
            </div>
            <Inspector label="Input" value={selected.input} />
            <Inspector
              label={selected.error ? "Error" : "Output"}
              value={selected.error ?? selected.output}
            />
          </aside>
        )}
      </div>
    </main>
  );
}
function Inspector({ label, value }: { label: string; value: unknown }) {
  return (
    <section className="mt-5">
      <h3 className="mb-2 text-[11px] font-medium uppercase tracking-wider text-[var(--muted)]">
        {label}
      </h3>
      <pre className="mono overflow-auto rounded-md border border-[var(--line)] bg-[#101010] p-3 text-xs leading-5 text-[#d8d8d3]">
        {value === undefined ? "Not available yet" : JSON.stringify(value, null, 2)}
      </pre>
    </section>
  );
}
