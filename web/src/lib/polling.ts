import { onScopeDispose, ref, shallowRef, watch } from "vue";
import { ApiError } from "./api";

export function message(error: unknown): string {
  return error instanceof Error ? error.message : "The request failed.";
}

export function backoff(failures: number, interval: number): number {
  return Math.min(15000, interval * 2 ** Math.min(failures, 4));
}

export function usePolling(
  load: (signal: AbortSignal) => Promise<boolean | void>,
  interval: number,
) {
  const pending = ref(false);
  const error = shallowRef<unknown>();
  let request: AbortController | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let failures = 0;
  let stopped = false;

  function interrupt() {
    request?.abort();
    request = undefined;
    clearTimeout(timer);
    pending.value = false;
  }

  async function refresh() {
    if (stopped || document.hidden || request) return;
    clearTimeout(timer);
    const current = new AbortController();
    request = current;
    let keepGoing = true;
    pending.value = true;
    try {
      keepGoing = (await load(current.signal)) !== false;
      if (!current.signal.aborted) {
        error.value = undefined;
        failures = 0;
      }
    } catch (cause) {
      if (!current.signal.aborted) {
        error.value = cause;
        failures++;
        if (
          cause instanceof ApiError &&
          cause.status < 500 &&
          cause.status !== 429
        )
          keepGoing = false;
      }
    } finally {
      if (request === current) {
        request = undefined;
        pending.value = false;
        if (keepGoing && !stopped && !document.hidden) {
          timer = setTimeout(() => void refresh(), backoff(failures, interval));
        }
      }
    }
  }

  function reset() {
    interrupt();
    error.value = undefined;
    failures = 0;
    void refresh();
  }

  function visibility() {
    if (document.hidden) interrupt();
    else void refresh();
  }

  document.addEventListener("visibilitychange", visibility);
  onScopeDispose(() => {
    stopped = true;
    interrupt();
    document.removeEventListener("visibilitychange", visibility);
  });
  return { pending, error, refresh, reset };
}

export function useResource<T>(
  key: () => unknown,
  load: (signal: AbortSignal) => Promise<T>,
  interval = 1750,
) {
  const data = shallowRef<T>();
  const stream = usePolling(async (signal) => {
    const value = await load(signal);
    if (!signal.aborted) data.value = value;
  }, interval);
  watch(
    key,
    () => {
      data.value = undefined;
      stream.reset();
    },
    { immediate: true, flush: "sync" },
  );
  return { data, ...stream };
}
