ALTER TABLE jobs ADD COLUMN last_heartbeat_at INTEGER;
CREATE INDEX jobs_running_heartbeat_idx
    ON jobs(last_heartbeat_at, id) WHERE state = 'running';
