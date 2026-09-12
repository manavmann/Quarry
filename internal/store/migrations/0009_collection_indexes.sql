CREATE INDEX runs_cursor_idx ON runs(created_at DESC, id DESC);
CREATE INDEX runs_state_cursor_idx ON runs(state, created_at DESC, id DESC);
CREATE INDEX runners_cursor_idx ON runners(registered_at, id);
CREATE INDEX jobs_running_runner_idx ON jobs(runner_id, id) WHERE state = 'running';
ALTER TABLE jobs ADD COLUMN position INTEGER NOT NULL DEFAULT 0;
UPDATE jobs SET position = rowid;
CREATE INDEX jobs_run_cursor_idx ON jobs(run_id, position, id);
