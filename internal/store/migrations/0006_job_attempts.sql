CREATE TABLE job_attempts (
    job_id       TEXT    NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt      INTEGER NOT NULL CHECK (attempt > 0),
    state        TEXT    NOT NULL CHECK (state IN ('succeeded', 'failed', 'cancelled')),
    runner_id    TEXT,
    started_at   INTEGER,
    finished_at  INTEGER NOT NULL,
    failure_kind TEXT,
    exit_code    INTEGER,
    error        TEXT,
    PRIMARY KEY (job_id, attempt)
);

-- Completed legacy jobs still hold the final attempt's exact metadata.
INSERT INTO job_attempts
SELECT id, attempt, state, runner_id, started_at, finished_at, failure_kind, exit_code, error
FROM jobs
WHERE attempt > 0 AND state IN ('succeeded', 'failed', 'cancelled')
  AND started_at IS NOT NULL AND finished_at IS NOT NULL;

-- Earlier attempts live in the event timeline. The first outcome wins
-- when a job was cancelled while queued after a failed attempt.
WITH claims AS (
    SELECT job_id, json_extract(detail_json, '$.attempt') AS attempt,
           json_extract(detail_json, '$.runner_id') AS runner_id, created_at
    FROM events
    WHERE type = 'job.claimed' AND json_valid(detail_json)
),
outcomes AS (
    SELECT job_id, type, detail_json, created_at,
           json_extract(detail_json, '$.attempt') AS attempt,
           row_number() OVER (
               PARTITION BY job_id, json_extract(detail_json, '$.attempt') ORDER BY id
           ) AS occurrence
    FROM events
    WHERE type IN ('job.requeued', 'job.succeeded', 'job.failed', 'job.cancelled')
      AND json_valid(detail_json)
)
INSERT INTO job_attempts
SELECT jobs.id, outcomes.attempt,
       CASE outcomes.type
           WHEN 'job.succeeded' THEN 'succeeded'
           WHEN 'job.cancelled' THEN 'cancelled'
           ELSE 'failed'
       END,
       claims.runner_id, claims.created_at, outcomes.created_at,
       json_extract(outcomes.detail_json, '$.failure_kind'),
       json_extract(outcomes.detail_json, '$.exit_code'),
       json_extract(outcomes.detail_json, '$.error')
FROM outcomes
JOIN jobs ON jobs.id = outcomes.job_id
JOIN claims ON claims.job_id = outcomes.job_id AND claims.attempt = outcomes.attempt
WHERE outcomes.occurrence = 1 AND outcomes.attempt > 0
ON CONFLICT (job_id, attempt) DO NOTHING;
