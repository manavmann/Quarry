package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestMigrateAttemptsFromLegacyJobsAndEvents(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL)`)
	for _, m := range migrations {
		if m.version > 5 {
			break
		}
		exec(m.sql)
		exec(`INSERT INTO schema_migrations VALUES (?, ?, 1)`, m.version, m.name)
	}
	exec(`INSERT INTO runs (id, source_key, pipeline_yaml, trigger, state, created_at)
	      VALUES ('run', 'src', 'name: old', 'cli', 'failed', 1)`)
	exec(`INSERT INTO jobs (id, run_id, name, spec_json, state, attempt, runner_id, failure_kind, exit_code, queued_at, started_at, finished_at)
	      VALUES ('job', 'run', 'compile', '{}', 'failed', 2, 'next', 'exit_code', 7, 5, 6, 8)`)
	exec(`INSERT INTO events (run_id, job_id, type, detail_json, created_at) VALUES
	      ('run', 'job', 'job.claimed', '{"attempt":1,"runner_id":"first"}', 2),
	      ('run', 'job', 'job.requeued', '{"attempt":1,"failure_kind":"infra","error":"pull failed"}', 4),
	      ('run', 'job', 'job.claimed', '{"attempt":2,"runner_id":"next"}', 7),
	      ('run', 'job', 'job.failed', '{"attempt":2,"failure_kind":"exit_code","exit_code":7}', 9)`)
	exec(`INSERT INTO log_chunks VALUES ('job', 1, 1, X'6162')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	s, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	attempts, err := s.ListJobAttempts(ctx, s.Reader(), "job")
	if err != nil || len(attempts) != 2 {
		t.Fatalf("attempts = %+v, %v", attempts, err)
	}
	second, first := attempts[0], attempts[1]
	if second.Attempt != 2 || second.StartedAt != 6 || second.FinishedAt != 8 ||
		second.RunnerID != "next" || second.ExitCode == nil || *second.ExitCode != 7 {
		t.Errorf("latest attempt should use the job's exact timestamps and verdict: %+v", second)
	}
	if first.Attempt != 1 || first.State != JobFailed || first.RunnerID != "first" ||
		first.FailureKind != FailureInfra || first.Error != "pull failed" ||
		first.StartedAt != 2 || first.FinishedAt != 4 {
		t.Errorf("earlier attempt should use the audit timeline: %+v", first)
	}
	var data []byte
	if err := s.Reader().QueryRowContext(ctx, `SELECT data FROM log_chunks WHERE job_id = 'job' AND attempt = 1`).Scan(&data); err != nil || string(data) != "ab" {
		t.Fatalf("old log chunk = %q, %v", data, err)
	}
}
