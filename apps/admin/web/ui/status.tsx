import type { RunStatus, TaskStatus } from "../../src/types.ts";
const colors: Record<RunStatus | TaskStatus, string> = {
  waiting: "#777",
  running: "#7aa2f7",
  retrying: "#e8b86d",
  completed: "#75c991",
  failed: "#ef7777",
};
export function Status({ value }: { value: RunStatus | TaskStatus }) {
  return (
    <span className="inline-flex items-center gap-1.5 text-xs capitalize text-[var(--muted)]">
      <i
        className="h-1.5 w-1.5 rounded-full"
        style={{ background: colors[value] }}
      />
      {value}
    </span>
  );
}
export function duration(start?: string, end?: string, now = Date.now()) {
  if (!start) return "—";
  const ms = Math.max(0, (end ? Date.parse(end) : now) - Date.parse(start));
  if (ms < 1000) return `${ms}ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.floor(ms / 60_000)}m ${Math.floor((ms % 60_000) / 1000)}s`;
}
