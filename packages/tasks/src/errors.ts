/** Throw from a task to fail it at once, with no retry. */
export class NonRetryableError extends Error {
  override name = "NonRetryableError";
}

export class InputValidationError extends Error {
  override name = "InputValidationError";
  constructor(
    readonly taskId: string,
    readonly issues: ReadonlyArray<{ message: string; path?: ReadonlyArray<unknown> }>,
  ) {
    super(`invalid input for "${taskId}": ${issues.map(formatIssue).join("; ")}`);
  }
}

function formatIssue(issue: { message: string; path?: ReadonlyArray<unknown> }): string {
  const path = issue.path
    ?.map((p) => (typeof p === "object" && p !== null && "key" in p ? p.key : p))
    .join(".");
  return path ? `${path}: ${issue.message}` : issue.message;
}

export function isNonRetryable(err: unknown): boolean {
  return (
    err instanceof NonRetryableError ||
    err instanceof InputValidationError ||
    (err instanceof Error && err.name === "NonRetryableError")
  );
}
