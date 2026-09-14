const clock = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

let serverClockOffset = 0;

export function readServerClock(value: string | null) {
  const millis = Number(value);
  serverClockOffset =
    millis > 0 && Number.isSafeInteger(millis) ? millis - Date.now() : 0;
}

export function timestamp(ms?: number): string {
  return ms ? clock.format(ms) : "—";
}

export function duration(
  start?: number,
  finish?: number,
  now = Date.now() + serverClockOffset,
): string {
  if (!start) return "—";
  const seconds = Math.max(0, Math.floor(((finish || now) - start) / 1000));
  if (seconds < 60) return seconds + "s";
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return minutes + "m " + (seconds % 60) + "s";
  return Math.floor(minutes / 60) + "h " + (minutes % 60) + "m";
}

export function bytes(size: number): string {
  if (size < 1024) return size + " B";
  if (size < 1024 * 1024) return (size / 1024).toFixed(1) + " KiB";
  return (size / (1024 * 1024)).toFixed(1) + " MiB";
}
