export interface Logger {
  info(message: string, ...args: unknown[]): void;
  warn(message: string, ...args: unknown[]): void;
  error(message: string, ...args: unknown[]): void;
}

type Level = keyof Logger;

// Same ANSI codes as `level_style` in rust/logging.rs.
const LEVEL_STYLE: Record<Level, string> = {
  info: "\x1b[32m",
  warn: "\x1b[33m",
  error: "\x1b[1m\x1b[31m",
};

function useColor(stream: NodeJS.WriteStream): boolean {
  const force = process.env.CLICOLOR_FORCE ?? process.env.FORCE_COLOR;
  if (force !== undefined && force !== "" && force !== "0" && force !== "false") return true;
  if (process.env.NO_COLOR) return false;
  return stream.isTTY === true;
}

function line(level: Level, stream: NodeJS.WriteStream, message: string): string {
  const tag = `[${level.toUpperCase()}]`;
  const styled = useColor(stream) ? `${LEVEL_STYLE[level]}${tag}\x1b[0m` : tag;
  return `${new Date().toISOString()} ${styled} ${message}`;
}

/** Writes `2026-11-17T10:42:03.120Z [INFO] my-project:my-task:run-id message`. */
export const consoleLogger: Logger = {
  info: (m, ...a) => console.info(line("info", process.stdout, m), ...a),
  warn: (m, ...a) => console.warn(line("warn", process.stderr, m), ...a),
  error: (m, ...a) => console.error(line("error", process.stderr, m), ...a),
};

export function scoped(logger: Logger, scope: string): Logger {
  return {
    info: (m, ...a) => logger.info(`${scope} ${m}`, ...a),
    warn: (m, ...a) => logger.warn(`${scope} ${m}`, ...a),
    error: (m, ...a) => logger.error(`${scope} ${m}`, ...a),
  };
}

export function taskScope(projectId: string, taskId: string, runId: string): string {
  return `${projectId}:${taskId}:${runId}`;
}
