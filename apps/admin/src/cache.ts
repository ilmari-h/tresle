/** Holds the last value that `load` returned. */
export class Cache<T> {
  private current?: { value: T };
  private loading?: Promise<T>;

  constructor(private readonly load: () => Promise<T>) {}

  /**
   * Returns the cached value at once, also while a refresh runs.
   * Only before the first load does it wait for `load` to finish.
   */
  async get(): Promise<T> {
    return this.current ? this.current.value : this.refresh();
  }

  /**
   * Calls `load` and replaces the cached value with the result.
   * If a refresh already runs, it returns that refresh. If `load` fails, the old value stays.
   */
  refresh(): Promise<T> {
    this.loading ??= this.load()
      .then((value) => {
        this.current = { value };
        return value;
      })
      .finally(() => {
        this.loading = undefined;
      });
    return this.loading;
  }
}

/**
 * Refreshes the cache now, and again `intervalMs` after each refresh ends.
 * It logs a failed refresh and continues. Returns a function that stops the timer.
 */
export function refreshPeriodically<T>(
  name: string,
  cache: Cache<T>,
  intervalMs: number,
): () => void {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let stopped = false;

  const tick = async () => {
    try {
      await cache.refresh();
    } catch (error) {
      console.error(`cache "${name}": refresh failed, the old value stays:`, error);
    }
    if (!stopped) timer = setTimeout(() => void tick(), intervalMs);
  };
  void tick();

  return () => {
    stopped = true;
    clearTimeout(timer);
  };
}
