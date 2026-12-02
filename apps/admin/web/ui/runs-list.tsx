import { useEffect, useState } from "react";
import type { RunListResponse, RunSummary } from "../../src/types.ts";
import { Status, duration } from "./status.tsx";

function runKey(run: RunSummary): string {
  return `${run.projectId}/${run.runId}`;
}

export function RunsList() {
  const [data, setData] = useState<RunListResponse>({ runs: [] });
  const [loading, setLoading] = useState(false);
  const [, tick] = useState(0);
  useEffect(() => {
    async function refresh() {
      const r = await fetch("/api/runs?limit=100", { cache: "no-store" });
      if (r.ok) {
        const fresh: RunListResponse = await r.json();
        setData((previous) => {
          const byId = new Map(previous.runs.map((run) => [runKey(run), run]));
          for (const run of fresh.runs) byId.set(runKey(run), run);
          return {
            runs: [...byId.values()].sort((a, b) => b.startedAt.localeCompare(a.startedAt)),
            nextCursor: previous.runs.length > 100 ? previous.nextCursor : fresh.nextCursor,
          };
        });
      }
    }
    void refresh();
    const poll = setInterval(() => void refresh(), 2000);
    const clock = setInterval(() => tick((x) => x + 1), 1000);
    return () => {
      clearInterval(poll);
      clearInterval(clock);
    };
  }, []);
  async function loadMore() {
    if (!data.nextCursor || loading) return;
    setLoading(true);
    try {
      const r = await fetch(`/api/runs?limit=100&cursor=${encodeURIComponent(data.nextCursor)}`, {
        cache: "no-store",
      });
      if (r.ok) {
        const next: RunListResponse = await r.json();
        setData((previous) => ({
          runs: [
            ...previous.runs,
            ...next.runs.filter((run) => !previous.runs.some((old) => runKey(old) === runKey(run))),
          ],
          nextCursor: next.nextCursor,
        }));
      }
    } finally {
      setLoading(false);
    }
  }
  return (
    <main className="mx-auto max-w-6xl px-5 py-5">
      <header className="mb-5 flex items-end justify-between border-b border-[var(--line)] pb-4">
        <div>
          <div className="text-xs font-medium uppercase tracking-[.22em] text-[var(--blue)]">
            Tresle
          </div>
          <h1 className="mt-1 text-xl font-semibold">Workflow invocations</h1>
        </div>
        <div className="text-xs text-[var(--muted)]">Polling every 2 seconds</div>
      </header>
      <div className="overflow-hidden rounded-lg border border-[var(--line)] bg-[var(--panel)]">
        <div className="grid grid-cols-[1fr_120px_150px_120px_110px_90px] gap-3 border-b border-[var(--line)] px-4 py-2 text-[11px] uppercase tracking-wider text-[var(--muted)]">
          <span>Workflow</span>
          <span>Project</span>
          <span>Run</span>
          <span>Status</span>
          <span>Duration</span>
          <span>Progress</span>
        </div>
        {data.runs.length === 0 ? (
          <div className="px-4 py-10 text-center text-sm text-[var(--muted)]">
            No workflow invocations in retained history.
          </div>
        ) : (
          data.runs.map((run) => (
            <a
              key={runKey(run)}
              href={`/web/${encodeURIComponent(run.projectId)}/${encodeURIComponent(run.runId)}`}
              className="grid grid-cols-[1fr_120px_150px_120px_110px_90px] gap-3 border-b border-[var(--line)] px-4 py-3 text-sm transition hover:bg-white/[.025] last:border-0"
            >
              <strong className="truncate font-medium">{run.workflowId}</strong>
              <span className="truncate text-xs text-[var(--muted)]">{run.projectId}</span>
              <span className="mono truncate text-xs text-[var(--muted)]">{run.runId}</span>
              <Status value={run.status} />
              <span className="mono text-xs">{duration(run.startedAt, run.finishedAt)}</span>
              <span className="text-xs text-[var(--muted)]">
                {run.completed}/{run.total}
              </span>
            </a>
          ))
        )}
      </div>
      {data.nextCursor && (
        <button
          onClick={() => void loadMore()}
          disabled={loading}
          className="mt-4 rounded border border-[var(--line)] px-3 py-2 text-xs text-[var(--muted)] hover:text-[var(--text)] disabled:opacity-50"
        >
          {loading ? "Loading…" : "Load more"}
        </button>
      )}
    </main>
  );
}
