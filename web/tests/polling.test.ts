import { effectScope, ref } from "vue";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { ApiError } from "../src/lib/api";
import { backoff, usePolling, useResource } from "../src/lib/polling";

let hidden = false;
let scope: ReturnType<typeof effectScope>;

beforeEach(() => {
  vi.useFakeTimers();
  hidden = false;
  vi.spyOn(document, "hidden", "get").mockImplementation(() => hidden);
  scope = effectScope();
});
afterEach(() => {
  scope.stop();
  vi.useRealTimers();
  vi.restoreAllMocks();
});

test("backoff grows and caps at fifteen seconds", () => {
  expect([backoff(0, 1000), backoff(2, 1000), backoff(20, 1000)]).toEqual([
    1000, 4000, 15000,
  ]);
});

test("polling never overlaps requests", async () => {
  let finish!: () => void;
  const load = vi.fn(
    () =>
      new Promise<void>((resolve) => {
        finish = resolve;
      }),
  );
  const poll = scope.run(() => usePolling(load, 100))!;
  void poll.refresh();
  await poll.refresh();
  await vi.advanceTimersByTimeAsync(500);
  expect(load).toHaveBeenCalledTimes(1);
  finish();
  await vi.advanceTimersByTimeAsync(100);
  expect(load).toHaveBeenCalledTimes(2);
});

test("hidden tabs abort outstanding requests and resume on return", async () => {
  const signals: AbortSignal[] = [];
  const load = vi.fn(async (signal: AbortSignal) => {
    signals.push(signal);
  });
  const poll = scope.run(() => usePolling(load, 100))!;
  void poll.refresh();
  hidden = true;
  document.dispatchEvent(new Event("visibilitychange"));
  await vi.advanceTimersByTimeAsync(400);
  expect(signals[0].aborted).toBe(true);
  expect(load).toHaveBeenCalledTimes(1);
  hidden = false;
  document.dispatchEvent(new Event("visibilitychange"));
  expect(load).toHaveBeenCalledTimes(2);
});

test("disposal aborts the final request and never fetches again", async () => {
  let signal!: AbortSignal;
  const load = vi.fn(async (current: AbortSignal) => {
    signal = current;
  });
  const poll = scope.run(() => usePolling(load, 100))!;
  void poll.refresh();
  scope.stop();
  await vi.advanceTimersByTimeAsync(500);
  expect(signal.aborted).toBe(true);
  expect(load).toHaveBeenCalledTimes(1);
});

test("route changes ignore late data from the previous request", async () => {
  const key = ref("first");
  const finishes: ((value: string) => void)[] = [];
  const resource = scope.run(() =>
    useResource(
      () => key.value,
      () => new Promise<string>((resolve) => finishes.push(resolve)),
      100,
    ),
  )!;
  key.value = "second";
  finishes[1]("replacement");
  await vi.advanceTimersByTimeAsync(0);
  finishes[0]("stale");
  await vi.advanceTimersByTimeAsync(0);
  expect(resource.data.value).toBe("replacement");
});

test("poll retries with backoff and clears error after recovery", async () => {
  const load = vi
    .fn()
    .mockRejectedValueOnce(new ApiError(502, "unavailable"))
    .mockResolvedValue(undefined);
  const poll = scope.run(() => usePolling(load, 100))!;
  await poll.refresh();
  expect(poll.error.value).toMatchObject({ status: 502 });
  await vi.advanceTimersByTimeAsync(100);
  expect(load).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(100);
  expect(load).toHaveBeenCalledTimes(2);
  expect(poll.error.value).toBeUndefined();
});

test("authentication errors stop automatic polling", async () => {
  const load = vi.fn().mockRejectedValue(new ApiError(401, "sign in"));
  const poll = scope.run(() => usePolling(load, 100))!;
  await poll.refresh();
  await vi.advanceTimersByTimeAsync(500);
  expect(load).toHaveBeenCalledTimes(1);
});
