import { useEffect, useState } from "react";
import type { RunStatus, TaskStatus } from "../../src/types.ts";
const colors: Record<RunStatus | TaskStatus, string> = {
  running: "#7aa2f7",
  retrying: "#e8b86d",
  completed: "#75c991",
  failed: "#ef7777",
};
/**
 * The status as text with a colored dot in front.
 * With `checkWhenCompleted`, a completed status shows a check mark instead of the dot.
 */
export function Status({
  value,
  checkWhenCompleted = false,
}: {
  value: RunStatus | TaskStatus;
  checkWhenCompleted?: boolean;
}) {
  return (
    <span className="inline-flex items-center gap-1.5 text-xs capitalize text-[var(--muted)]">
      {checkWhenCompleted && value === "completed" ? (
        <CheckIcon />
      ) : (
        <i className="h-1.5 w-1.5 rounded-full" style={{ background: colors[value] }} />
      )}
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

/**
 * A thin neon-green bar. While the task runs, diagonal stripes move to the right.
 * When the task is done, the bar is flat green.
 */
export function TaskBar({ done }: { done: boolean }) {
  const style = done ? "task-bar-done" : "running-bar";
  return <div className={`${style} h-1.5 min-w-0 flex-1 rounded-full`} />;
}

/** A green check mark icon. */
export function CheckIcon() {
  return (
    <svg viewBox="0 0 16 16" className="h-3 w-3 shrink-0" fill="none" aria-label="completed">
      <path
        d="M3 8.5l3 3 7-7"
        stroke="#1fb80a"
        strokeWidth="2"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </svg>
  );
}

/** Seconds since `start`, with one decimal, for example "1.3s". Updates every 100 ms. */
export function Elapsed({ start }: { start?: string }) {
  const [now, setNow] = useState(Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 100);
    return () => clearInterval(timer);
  }, []);
  if (!start) return null;
  const seconds = Math.max(0, now - Date.parse(start)) / 1000;
  return <span className="mono text-[10px] text-[var(--muted)]">{seconds.toFixed(1)}s</span>;
}
