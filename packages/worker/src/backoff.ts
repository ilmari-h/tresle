export interface ExponentialBackoff {
  /** Default 500. */
  initialMs?: number;
  /** Default 2. */
  factor?: number;
  /** Default 30000. */
  maxMs?: number;
}

/**
 * Delay in ms before the next pull, by the count of consecutive failures (starts at 1).
 * An array is a fixed schedule: failure N uses entry N-1, and the last entry repeats.
 */
export type PullBackoff = ExponentialBackoff | readonly number[] | ((failures: number) => number);

export function toDelayFn(backoff: PullBackoff = {}): (failures: number) => number {
  if (typeof backoff === "function") return backoff;
  if (isSchedule(backoff)) {
    if (backoff.length === 0)
      throw new Error("pullBackoff: the schedule must have at least one entry");
    if (backoff.some((ms) => !Number.isFinite(ms) || ms < 0)) {
      throw new Error("pullBackoff: each schedule entry must be a finite number >= 0");
    }
    return (failures) => backoff[Math.min(failures, backoff.length) - 1]!;
  }
  const { initialMs = 500, factor = 2, maxMs = 30_000 } = backoff;
  if (!(initialMs > 0)) throw new Error("pullBackoff.initialMs must be > 0");
  if (!(factor >= 1)) throw new Error("pullBackoff.factor must be >= 1");
  if (!(maxMs >= initialMs)) throw new Error("pullBackoff.maxMs must be >= initialMs");
  return (failures) => Math.min(maxMs, initialMs * factor ** (failures - 1));
}

function isSchedule(backoff: PullBackoff): backoff is readonly number[] {
  return Array.isArray(backoff);
}

/** Resolves after `ms`, or at once when `signal` aborts. */
export function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener("abort", done, { once: true });
  });
}
