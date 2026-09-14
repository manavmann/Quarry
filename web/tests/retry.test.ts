import { createPinia, setActivePinia } from "pinia";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { ApiError, api, type Job } from "../src/lib/api";
import { canRetry, useRetryStore } from "../src/stores/retry";

const failed: Job = {
  id: "j",
  name: "compile",
  run_id: "r",
  state: "failed",
  attempt: 1,
  max_attempts: 3,
  queued_at: 1,
  failure_kind: "exit_code",
  spec: { Needs: [] },
};

beforeEach(() => setActivePinia(createPinia()));
afterEach(() => vi.restoreAllMocks());

test("exit-code failures are eligible for manual retry", () => {
  expect(canRetry(failed, false)).toBe(true);
});

test("explicit run cancellation blocks a previously failed job", () => {
  expect(canRetry(failed, true)).toBe(false);
});

test("running and skipped jobs cannot be retried", () => {
  expect(canRetry({ ...failed, state: "running" }, false)).toBe(false);
  expect(canRetry({ ...failed, state: "skipped" }, false)).toBe(false);
});

test("cancelled attempts cannot be retried", () => {
  expect(canRetry({ ...failed, failure_kind: "cancelled" }, false)).toBe(false);
});

test("simultaneous retry confirmations share one request and loading state", async () => {
  let resolve!: (job: Job) => void;
  const request = vi.spyOn(api, "retry").mockImplementation(
    () =>
      new Promise((done) => {
        resolve = done;
      }),
  );
  const retry = useRetryStore();
  const first = retry.retry("j");
  const second = retry.retry("j");
  expect(retry.pending.has("j")).toBe(true);
  resolve({ ...failed, state: "queued" });
  await expect(Promise.all([first, second])).resolves.toEqual([
    { ...failed, state: "queued" },
    { ...failed, state: "queued" },
  ]);
  expect(request).toHaveBeenCalledTimes(1);
  expect(retry.pending.has("j")).toBe(false);
});

test("retry reuses its key after an ambiguous failure and rotates it after success", async () => {
  const request = vi
    .spyOn(api, "retry")
    .mockRejectedValueOnce(new ApiError(502, "network"))
    .mockResolvedValue({ ...failed, state: "queued" });
  const retry = useRetryStore();
  await expect(retry.retry("j")).rejects.toThrow("network");
  await retry.retry("j");
  await retry.retry("j");
  expect(request.mock.calls[0][1]).toMatch(/^[0-9a-f-]{36}$/);
  expect(request.mock.calls[1][1]).toBe(request.mock.calls[0][1]);
  expect(request.mock.calls[2][1]).not.toBe(request.mock.calls[1][1]);
});

test("definitive conflict clears the key for another operator decision", async () => {
  const request = vi
    .spyOn(api, "retry")
    .mockRejectedValueOnce(new ApiError(409, "run changed"))
    .mockResolvedValue(failed);
  const retry = useRetryStore();
  await expect(retry.retry("j")).rejects.toThrow("run changed");
  await retry.retry("j");
  expect(request.mock.calls[0][1]).not.toBe(request.mock.calls[1][1]);
});
