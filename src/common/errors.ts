// An error's message with what it wraps: the Kafka client reports "Producing messages
// failed." and keeps the broker's reasons in `errors` (an AggregateError) and `cause`.
export function errorDetail(err: unknown, depth = 0): string {
  if (!(err instanceof Error)) return String(err);
  const e = err as Error & { errors?: unknown[]; cause?: unknown };
  const inner = [
    ...(Array.isArray(e.errors) ? e.errors : []),
    ...(e.cause !== undefined ? [e.cause] : []),
  ];
  if (inner.length === 0 || depth >= 3) return e.message;
  const parts = [...new Set(inner.map((x) => errorDetail(x, depth + 1)))];
  return `${e.message} (${parts.slice(0, 3).join('; ')})`;
}
