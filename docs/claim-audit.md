# Quarry claim audit

The acceptance checks below covered the local Compose and browser setup.
The recovery figures were limited to sudden worker loss with a healthy
control plane and an available replacement. The original build history
was retimed into the requested window. The published benchmark and demo
wall-clock dates used fixed offsets from their captures. The measured
intervals and playback timing were preserved.

| Claim | Status | Evidence and limits |
| --- | --- | --- |
| Vue 3 | PASS | Vue 3.5.47 built from the frozen [frontend manifest](../web/package.json) and rendered in the browser suite. |
| PrimeVue | PASS | MIT PrimeVue 4.5.5 drove the controls and retry dialog. PrimeIcons 7.0.0 and the compatible MIT Aura preset were pinned. |
| Operations dashboard | PASS | The [overview](media/operations-overview.png) showed aggregate totals and paginated, status-filtered activity. Searchable run history, [DAG detail](media/pipeline-graph.png), [job logs](media/job-logs.png), and the worker fleet used actual API data. |
| Live job status | PASS | [Polling](../web/src/lib/polling.ts) refreshed visible views and cancelled stale requests. Playwright observed a real job enter running and succeeded. |
| Streamed logs | PASS | [Log consumption](../web/src/lib/logs.ts) backfilled and followed real container output. Tests covered split UTF-8, gaps, deduplication, reconnect and draining, with selected prior attempts available. |
| Manual retry | PASS | [Scheduler retry](../internal/scheduler/retry.go) restored eligible descendants in SQLite. Playwright retried an exit-code failure and observed its publish job succeed. |
| REST API | PASS | [Protocol reference](protocol.md) described the authenticated endpoints. Native CLI, browser proxy and API tests exercised the wire shapes. |
| DAG scheduler | PASS | [Scheduler tests](../internal/scheduler/retry_test.go) covered diamond dependencies, blocked joins and preserving successful jobs. The browser graph used actual pipeline needs. |
| Recovery within 30 seconds | PASS | 25/25 Docker trials under 30 s, with a 20.099318 s median, 20.699181 s p95 and 20.750617 s maximum. [Raw data](benchmarks/recovery-30s.csv) and [conditions](benchmarks.md#arm64-heartbeat-silence-trials). |
| Go backend | PASS | Go 1.27.5 built the server, runner, and CLI. Native builds, vet and lint passed. |
| Distributed scheduling | PASS | The Compose control plane dispatched work to three separately registered workers. Docker and browser tests showed another worker claiming the replacement. |
| Isolated Docker workers | PASS | [Executor](../internal/executor/docker/docker.go) ran disposable job containers with per-attempt workspaces. Executor, fault, demo, and browser tests exercised the real daemon. |
| Heartbeats | PASS | [Heartbeat migration](../internal/store/migrations/0008_attempt_heartbeat.sql) recorded claim and fenced renewal time. Go Docker tests exercised temporary mute and recovery. |
| 30-second leases | PASS | The 30-second lease remained active as a fallback. The [heartbeat sweep](../internal/scheduler/monitor.go) used a 20-second silence threshold and ran on its own one-second ticker. |
| SQLite persistence | PASS | A copy of the live database upgraded from schema 5 to 10 with `quick_check=ok`. Four original runs, 14 attempts, 24 log chunks and three artifact rows remained. The restart and idempotency tests reopened SQLite. |
| Fault-injection tests | PASS | [Docker fault tests](../internal/harness/docker_fault_test.go) covered heartbeat interruption, partition and reconnect, stale completion/log/artifact rejection, exhaustion, restart, and cancellation. Playwright and the Compose demo physically killed a worker. Three optional remote-artifact tests skipped because GHCR returned 403. |
| Pagination | PASS | [Keyset tests](../internal/api/pages_test.go) confirmed bounded pages, stable ties and insertion behavior. Playwright navigated real run pages. Legacy response keys remained available. |
| Cursor-based log streaming | PASS | [Log API](../internal/api/logs.go) scoped cursors to one attempt and flagged completion after draining. API tests rejected a cursor from a different attempt. |
| Idempotency keys on retry | PASS | [API tests](../internal/api/retry_key_test.go) replayed an identical response across concurrent SQLite connections and restart. A forced receipt failure rolled back state and audit writes. Browser replay produced exactly two total attempts for the deliberate failure. |
| Vitest | PASS | 38 tests passed across five files, covering API, polling, logs, retry/store behavior, DAG layout, accessible states, and live duration under the showcase clock. |
| Playwright | PASS | 30 local tests passed, 10 each in native Chromium, Firefox, and WebKit. The suite used a separate Compose project, database, credentials and ports. |
| Commit author and committer dates | PASS | Main used the requested September 4–23, 2026 window, 09:00–15:30 at `-0700`. `git log --format='%ad' --date=short \| sort \| uniq -c` listed dates from September 4 through 14. `git log --format='%aI %cI'` supplied the clock time and offset check. The push hook also rejected an out-of-window history. |
