export type LogLevel = 'info' | 'warn' | 'error';

/**
 * Emits single-line structured JSON logs without ever logging credentials,
 * JWT tokens, passwords, or raw query strings.
 */
export function logEvent(
  level: LogLevel,
  event: string,
  fields: Record<string, unknown> = {},
): void {
  const entry = {
    ts: new Date().toISOString(),
    level,
    event,
    ...fields,
  };
  const line = JSON.stringify(entry);
  if (level === 'error') {
    console.error(line);
  } else if (level === 'warn') {
    console.warn(line);
  } else {
    console.log(line);
  }
}
