package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestPlaceShowcaseRunCopiesOnlySelectedTimeline(t *testing.T) {
	ctx := t.Context()
	sourcePath := filepath.Join(t.TempDir(), "original.db")
	const original int64 = 1796956686071
	const scheduled int64 = 1789405320000
	source, err := Open(ctx, sourcePath, WithClock(func() int64 { return original + 1500 }))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	err = source.Tx(ctx, func(tx *sql.Tx) error {
		run := newRun("release")
		run.State, run.CreatedAt, run.StartedAt, run.FinishedAt = RunFailed, original, original+23, original+1500
		unrelated := newRun("unrelated")
		unrelated.CreatedAt = original
		if err := source.CreateRun(ctx, tx, unrelated, nil, nil); err != nil {
			return err
		}
		exit := 7
		job := Job{ID: "unit", Name: "unit-tests", SpecJSON: []byte("{}"), State: JobFailed,
			Attempt: 1, ExitCode: &exit, QueuedAt: original + 73, StartedAt: original + 101, FinishedAt: original + 1500}
		if err := source.CreateRun(ctx, tx, run, []Job{job}, nil); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO job_attempts (job_id, attempt, state, started_at, finished_at, exit_code)
			VALUES ('unit', 1, 'failed', ?, ?, 7)`, job.StartedAt, job.FinishedAt); err != nil {
			return err
		}
		event := &Event{RunID: run.ID, JobID: job.ID, Type: "job.failed",
			DetailJSON: []byte(`{"started_at":1796956686172,"attempt":1,"exit_code":7}`)}
		return source.AppendEvent(ctx, tx, event)
	})
	if err != nil {
		t.Fatal(err)
	}

	demo, _ := openTemp(t)
	if err := demo.PlaceShowcaseRun(ctx, "release", scheduled, RunSucceeded, sourcePath); !errors.Is(err, ErrShowcaseRunUnavailable) {
		t.Fatalf("unexpected outcome error: %v", err)
	}
	for _, from := range []string{sourcePath, ""} {
		if err := demo.PlaceShowcaseRun(ctx, "release", scheduled, RunFailed, from); err != nil {
			t.Fatal(err)
		}
	}

	runs, err := demo.ListRuns(ctx, demo.Reader(), 0)
	if err != nil || len(runs) != 1 || runs[0].ID != "release" {
		t.Fatalf("showcase runs = %+v, %v", runs, err)
	}
	run := runs[0]
	if run.CreatedAt != scheduled || run.StartedAt != scheduled+23 || run.FinishedAt != scheduled+1500 {
		t.Fatalf("retimed run = %+v", run)
	}
	jobs, err := demo.ListJobs(ctx, demo.Reader(), run.ID)
	if err != nil || len(jobs) != 1 || jobs[0].StartedAt != scheduled+101 || jobs[0].FinishedAt != scheduled+1500 {
		t.Fatalf("retimed jobs = %+v, %v", jobs, err)
	}
	var started, finished int64
	if err := demo.Reader().QueryRowContext(ctx, "SELECT started_at, finished_at FROM job_attempts WHERE job_id = 'unit'").
		Scan(&started, &finished); err != nil || started != scheduled+101 || finished != scheduled+1500 {
		t.Fatalf("retimed attempt = %d–%d, %v", started, finished, err)
	}
	events, err := demo.ListEvents(ctx, demo.Reader(), run.ID, 0, 10)
	if err != nil || len(events) != 1 || events[0].CreatedAt != scheduled+1500 ||
		string(events[0].DetailJSON) != `{"started_at":1789405320101,"attempt":1,"exit_code":7}` {
		t.Fatalf("retimed events = %+v, %v", events, err)
	}
	unchanged, err := source.GetRun(ctx, source.Reader(), run.ID)
	if err != nil || unchanged.CreatedAt != original || unchanged.FinishedAt != original+1500 {
		t.Fatalf("original run = %+v, %v", unchanged, err)
	}
}
