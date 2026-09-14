import { readServerClock } from "./format";

export type State =
  | "pending"
  | "queued"
  | "running"
  | "succeeded"
  | "failed"
  | "cancelled"
  | "skipped"
  | "online"
  | "offline";

export const runStates = [
  "pending",
  "running",
  "succeeded",
  "failed",
  "cancelled",
] as const satisfies readonly State[];

export interface Page<T> {
  items: T[];
  next_cursor: string | null;
  has_more: boolean;
}
export interface Run {
  id: string;
  name?: string;
  state: State;
  ref?: string;
  commit_sha?: string;
  trigger: string;
  created_at: number;
  started_at?: number;
  finished_at?: number;
  job_count: number;
}
export interface Attempt {
  attempt: number;
  state: State;
  runner_id?: string;
  started_at?: number;
  finished_at?: number;
  failure_kind?: string;
  exit_code?: number;
  error?: string;
}
export interface Job extends Attempt {
  id: string;
  run_id: string;
  name: string;
  max_attempts: number;
  queued_at: number;
  lease_expires_at?: number;
  spec: { Needs?: string[] | null; Image?: string; needs?: string[] | null };
}
export interface Worker {
  id: string;
  name: string;
  state: State;
  capacity: number;
  active_jobs: number;
  last_seen_at: number;
  last_heartbeat_at?: number;
  registered_at: number;
  labels: Record<string, string>;
  version?: string;
}
export interface EventRow {
  id: number;
  run_id: string;
  job_id?: string;
  type: string;
  detail: Record<string, unknown>;
  created_at: number;
}
export interface Artifact {
  path: string;
  size_bytes: number;
  sha256: string;
  content_type: string;
}
export interface LogChunk {
  seq: number;
  data: string;
}
export interface LogPage extends Page<LogChunk> {
  attempt: number;
  complete: boolean;
  truncated: boolean;
}
export interface Counts {
  runs: Partial<Record<State, number>>;
  jobs: Partial<Record<State, number>>;
  runners: Partial<Record<State, number>>;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}

export function query(
  values: Record<string, string | number | null | undefined>,
): string {
  const q = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) {
    if (value != null && value !== "") q.set(key, String(value));
  }
  return q.size ? "?" + q : "";
}

export async function request<T>(
  path: string,
  options?: RequestInit,
): Promise<T> {
  const response = await fetch("/api" + path, {
    ...options,
    credentials: "same-origin",
  });
  if (!response.ok) {
    const messages: Record<number, string> = {
      401: "Your dashboard session needs credentials. Reload to sign in.",
      404: "This item could not be found.",
      502: "The control plane is unavailable.",
    };
    const payload = await response.json().catch(() => ({}));
    throw new ApiError(
      response.status,
      messages[response.status] || payload.error || "Request failed.",
    );
  }
  readServerClock(response.headers.get("X-Quarry-Clock"));
  return response.json() as Promise<T>;
}

const id = encodeURIComponent;
export const api = {
  overview: (signal?: AbortSignal) => request<Counts>("/overview", { signal }),
  runs: (
    filter: {
      q?: string;
      state?: string;
      cursor?: string | null;
      limit?: number;
    },
    signal?: AbortSignal,
  ) => request<Page<Run>>("/runs" + query(filter), { signal }),
  run: (run: string, signal?: AbortSignal) =>
    request<{ run: Run }>("/runs/" + id(run), { signal }).then((d) => d.run),
  jobs: (run: string, cursor: string | null, signal?: AbortSignal) =>
    request<Page<Job>>(
      "/runs/" + id(run) + "/jobs" + query({ cursor, limit: 200 }),
      { signal },
    ),
  job: (job: string, signal?: AbortSignal) =>
    request<Job>("/jobs/" + id(job), { signal }),
  attempts: (job: string, cursor: string | null, signal?: AbortSignal) =>
    request<Page<Attempt>>(
      "/jobs/" + id(job) + "/attempts" + query({ cursor, limit: 200 }),
      { signal },
    ),
  events: (run: string, cursor: string | null, signal?: AbortSignal) =>
    request<Page<EventRow>>(
      "/runs/" + id(run) + "/events" + query({ cursor, limit: 200 }),
      { signal },
    ),
  workers: (cursor: string | null, signal?: AbortSignal) =>
    request<Page<Worker>>("/runners" + query({ cursor, limit: 50 }), {
      signal,
    }),
  assignments: (worker: string, cursor: string | null, signal?: AbortSignal) =>
    request<Page<Job>>("/runners/" + id(worker) + "/jobs" + query({ cursor }), {
      signal,
    }),
  logs: (
    job: string,
    attempt: number,
    cursor: string | null,
    signal?: AbortSignal,
  ) =>
    request<LogPage>(
      "/jobs/" + id(job) + "/logs" + query({ attempt, cursor }),
      { signal },
    ),
  artifacts: (job: string, attempt: number, signal?: AbortSignal) =>
    allPages((cursor) =>
      request<Page<Artifact>>(
        "/jobs/" + id(job) + "/artifacts" + query({ attempt, cursor }),
        { signal },
      ),
    ),
  artifactUrl: (job: string, attempt: number, path: string) =>
    "/api/jobs/" +
    id(job) +
    "/artifacts/" +
    path.split("/").map(id).join("/") +
    query({ attempt }),
  retry: (job: string, key: string, signal?: AbortSignal) =>
    request<Job>("/jobs/" + id(job) + "/retry", {
      method: "POST",
      headers: { "Idempotency-Key": key, "X-Quarry-Request": "dashboard" },
      signal,
    }),
};

export async function allPages<T>(
  load: (cursor: string | null) => Promise<Page<T>>,
): Promise<T[]> {
  const out: T[] = [];
  const seen = new Set<string>();
  let cursor: string | null = null;
  do {
    const page = await load(cursor);
    out.push(...page.items);
    if (!page.has_more) return out;
    cursor = page.next_cursor;
    if (!cursor || seen.has(cursor))
      throw new Error("The server returned a repeated or missing cursor.");
    seen.add(cursor);
  } while (cursor);
  return out;
}
