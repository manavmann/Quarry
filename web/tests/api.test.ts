import { afterEach, expect, test, vi } from "vitest";
import { allPages, api, query, request } from "../src/lib/api";
import { duration } from "../src/lib/format";

afterEach(() => vi.unstubAllGlobals());

test("query keeps zero and escapes literal filters", () => {
  expect(query({ q: "a & b", attempt: 0, cursor: null, state: "" })).toBe(
    "?q=a+%26+b&attempt=0",
  );
});

test("empty query adds no delimiter", () => {
  expect(query({ q: undefined, state: "" })).toBe("");
});

test("job client escapes IDs and passes cancellation through fetch", async () => {
  const signal = new AbortController().signal;
  const fetch = vi.fn().mockResolvedValue(Response.json({ id: "a/b" }));
  vi.stubGlobal("fetch", fetch);
  await expect(api.job("a/b", signal)).resolves.toEqual({ id: "a/b" });
  expect(fetch).toHaveBeenCalledWith("/api/jobs/a%2Fb", {
    credentials: "same-origin",
    signal,
  });
});

test("showcase time keeps live durations on the server calendar", async () => {
  const demo = Date.parse("2026-09-14T17:12:10Z");
  vi.stubGlobal(
    "fetch",
    vi
      .fn()
      .mockResolvedValueOnce(
        Response.json({}, { headers: { "X-Quarry-Clock": String(demo) } }),
      )
      .mockResolvedValueOnce(Response.json({})),
  );
  await api.overview();
  expect(duration(demo - 4_000)).toBe("4s");
  expect(duration(demo - 4_000, demo - 2_000)).toBe("2s");
  await api.overview();
  expect(duration(Date.now() - 2_000)).toBe("2s");
});

test("authentication failure has sign-in recovery text", async () => {
  vi.stubGlobal(
    "fetch",
    vi
      .fn()
      .mockResolvedValue(
        Response.json({ error: "internal detail" }, { status: 401 }),
      ),
  );
  await expect(request("/overview")).rejects.toMatchObject({
    status: 401,
    message: expect.stringMatching(/sign in/),
  });
});

test("JSON 409 explains the refused retry", async () => {
  vi.stubGlobal(
    "fetch",
    vi
      .fn()
      .mockResolvedValue(
        Response.json({ error: "run was cancelled" }, { status: 409 }),
      ),
  );
  await expect(api.retry("job", "retry-key")).rejects.toMatchObject({
    status: 409,
    message: "run was cancelled",
  });
});

test("unavailable proxy response works even with a non-JSON body", async () => {
  vi.stubGlobal(
    "fetch",
    vi.fn().mockResolvedValue(new Response("offline", { status: 502 })),
  );
  await expect(request("/overview")).rejects.toMatchObject({
    status: 502,
    message: "The control plane is unavailable.",
  });
});

test("retry sends the supplied key and the dashboard origin marker", async () => {
  const fetch = vi.fn().mockResolvedValue(Response.json({ state: "queued" }));
  vi.stubGlobal("fetch", fetch);
  await api.retry("job", "retry-123");
  expect(fetch).toHaveBeenCalledWith(
    "/api/jobs/job/retry",
    expect.objectContaining({
      method: "POST",
      headers: {
        "Idempotency-Key": "retry-123",
        "X-Quarry-Request": "dashboard",
      },
    }),
  );
});

test("allPages walks opaque cursors in order and stops at the final page", async () => {
  const load = vi
    .fn()
    .mockResolvedValueOnce({ items: [1, 2], next_cursor: "a!", has_more: true })
    .mockResolvedValueOnce({ items: [3], next_cursor: null, has_more: false });
  expect(await allPages(load)).toEqual([1, 2, 3]);
  expect(load.mock.calls).toEqual([[null], ["a!"]]);
});

test("allPages rejects a repeated cursor", async () => {
  const load = vi
    .fn()
    .mockResolvedValue({ items: [1], next_cursor: "same", has_more: true });
  await expect(allPages(load)).rejects.toThrow(/cursor/);
  expect(load).toHaveBeenCalledTimes(2);
});

test("allPages rejects a missing continuation cursor", async () => {
  await expect(
    allPages(async () => ({ items: [], next_cursor: null, has_more: true })),
  ).rejects.toThrow(/cursor/);
});

test("artifact URLs encode each path segment separately", () => {
  expect(api.artifactUrl("a/b", 2, "dist/report #1.txt")).toBe(
    "/api/jobs/a%2Fb/artifacts/dist/report%20%231.txt?attempt=2",
  );
});
