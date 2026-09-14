import { effectScope, ref } from "vue";
import { afterEach, expect, test, vi } from "vitest";
import { api, type LogPage } from "../src/lib/api";
import { LogDecoder, useJobLogs } from "../src/lib/logs";

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});
const encoded = (...bytes: number[]) => btoa(String.fromCharCode(...bytes));
const row = (seq: number, data: string) => ({ seq, data });

test("log decoder decodes base64 payloads as bytes", () => {
  expect(new LogDecoder().append([row(1, btoa("build output\n"))])).toBe(
    "build output\n",
  );
});

test("log decoder joins UTF-8 sequences split across chunks", () => {
  const decoder = new LogDecoder();
  expect(decoder.append([row(1, encoded(0xe2, 0x82))])).toBe("");
  expect(decoder.append([row(2, encoded(0xac))])).toBe("€");
});

test("log decoder ignores duplicate and obsolete sequences", () => {
  const decoder = new LogDecoder();
  expect(decoder.append([row(1, btoa("a")), row(2, btoa("b"))])).toBe("ab");
  expect(
    decoder.append([row(2, btoa("b")), row(1, btoa("a")), row(3, btoa("c"))]),
  ).toBe("c");
});

test("draining emits a replacement character for a truncated UTF-8 suffix", () => {
  const decoder = new LogDecoder();
  expect(decoder.append([row(1, encoded(0xe2))])).toBe("");
  expect(decoder.finish()).toBe("�");
});

const page = (attempt: number, data: Partial<LogPage>): LogPage => ({
  attempt,
  items: [],
  next_cursor: null,
  has_more: false,
  complete: false,
  truncated: false,
  ...data,
});

test("log player drains pages, stops polling and resets on another attempt", async () => {
  vi.useFakeTimers();
  vi.spyOn(document, "hidden", "get").mockReturnValue(false);
  const spy = vi
    .spyOn(api, "logs")
    .mockResolvedValueOnce(
      page(1, {
        items: [row(1, btoa("one "))],
        has_more: true,
        next_cursor: "first",
      }),
    )
    .mockResolvedValueOnce(
      page(1, {
        items: [row(2, btoa("done"))],
        complete: true,
        truncated: true,
      }),
    )
    .mockResolvedValueOnce(
      page(2, { items: [row(1, btoa("two"))], complete: true }),
    );
  const scope = effectScope();
  const attempt = ref(1);
  try {
    const stream = scope.run(() =>
      useJobLogs(
        () => "job",
        () => attempt.value,
      ),
    )!;
    await vi.advanceTimersByTimeAsync(3000);
    expect(spy).toHaveBeenCalledTimes(2);
    expect(spy.mock.calls[1][2]).toBe("first");
    expect(stream.text.value).toBe("one done");
    expect(stream.truncated.value).toBe(true);
    attempt.value = 2;
    await vi.advanceTimersByTimeAsync(1000);
    expect(spy.mock.calls[2].slice(0, 3)).toEqual(["job", 2, null]);
    expect(stream.text.value).toBe("two");
    expect(stream.truncated.value).toBe(false);
  } finally {
    scope.stop();
  }
});

test("log player retries from the last committed cursor", async () => {
  vi.useFakeTimers();
  vi.spyOn(document, "hidden", "get").mockReturnValue(false);
  const spy = vi
    .spyOn(api, "logs")
    .mockResolvedValueOnce(
      page(1, { items: [row(1, btoa("a"))], next_cursor: "tail" }),
    )
    .mockRejectedValueOnce(new Error("network"))
    .mockResolvedValueOnce(
      page(1, { items: [row(2, btoa("b"))], complete: true }),
    );
  const scope = effectScope();
  try {
    const stream = scope.run(() =>
      useJobLogs(
        () => "job",
        () => 1,
      ),
    )!;
    await vi.advanceTimersByTimeAsync(3000);
    expect(spy.mock.calls.map((args) => args[2])).toEqual([
      null,
      "tail",
      "tail",
    ]);
    expect(stream.text.value).toBe("ab");
    expect(stream.complete.value).toBe(true);
  } finally {
    scope.stop();
  }
});
