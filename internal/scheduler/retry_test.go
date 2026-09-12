package scheduler

import (
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"quarry/internal/store"
)

func TestRetryRestoresDiamondAndKeepsSuccessfulJobs(t *testing.T) {
	s, st, _ := newScheduler(t, 30*time.Second)
	ctx := t.Context()
	runID, ids := dag(t, st, []string{"build", "independent", "left", "right", "join"}, map[string]spec{
		"build": {maxAtt: 1}, "left": {needs: []string{"build"}},
		"right": {needs: []string{"build"}}, "join": {needs: []string{"left", "right"}},
	})
	build := claim(t, s, "old", nil)
	complete(t, s, claim(t, s, "other", nil), ok)
	independent := getJob(t, st, ids["independent"])
	if err := appendLogs(t, s, build, chunk(1, "first attempt")); err != nil {
		t.Fatal(err)
	}
	code := 7
	previous := complete(t, s, build, Result{Status: store.JobFailed, FailureKind: store.FailureExitCode, ExitCode: &code, Error: "compile failed"})
	run := getRun(t, st, runID)
	for _, name := range []string{"left", "right", "join"} {
		wantState(t, st, ids[name], store.JobSkipped)
	}

	retried, err := s.Retry(ctx, build.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retried.State != store.JobQueued || retried.Attempt != 1 || retried.MaxAttempts != 2 ||
		retried.QueuedAt <= previous.QueuedAt || retried.FinishedAt != 0 || retried.StartedAt != 0 ||
		retried.RunnerID != "" || retried.FailureKind != "" || retried.ExitCode != nil || retried.Error != "" ||
		retried.LeaseExpiresAt != 0 || retried.CancelRequestedAt != 0 || retried.CancelReason != "" {
		t.Fatalf("retried = %+v", retried)
	}
	if reopened := getRun(t, st, runID); reopened.State != store.RunRunning ||
		reopened.FinishedAt != 0 || reopened.StartedAt != run.StartedAt {
		t.Fatalf("reopened = %+v, previous %+v", reopened, run)
	}
	for _, name := range []string{"left", "right", "join"} {
		restored := getJob(t, st, ids[name])
		if restored.State != store.JobPending || restored.FinishedAt != 0 {
			t.Fatalf("restored %s = %+v", name, restored)
		}
	}
	if got := getJob(t, st, independent.ID); got.State != store.JobSucceeded ||
		got.Attempt != independent.Attempt || got.FinishedAt != independent.FinishedAt {
		t.Fatalf("independent job changed: %+v", got)
	}
	if got := jobsTotal(s, store.JobQueued); got != 1 {
		t.Fatalf("queued transitions = %v", got)
	}
	if got := jobsTotal(s, store.JobPending); got != 3 {
		t.Fatalf("restored transitions = %v", got)
	}
	if _, err := s.Complete(ctx, build.ID, 1, ok); !errors.Is(err, ErrFenced) {
		t.Fatalf("old completion while queued = %v", err)
	}
	replacement := claim(t, s, "replacement", nil)
	if replacement.ID != build.ID || replacement.Attempt != 2 {
		t.Fatalf("replacement = %+v", replacement)
	}
	if _, err := s.Complete(ctx, build.ID, 1, ok); !errors.Is(err, ErrFenced) {
		t.Fatalf("old completion during replacement = %v", err)
	}
	if err := appendLogs(t, s, build, chunk(2, "stale")); !errors.Is(err, ErrFenced) {
		t.Fatalf("old log append = %v", err)
	}
	complete(t, s, replacement, ok)
	parallel := claimAll(t, s, "parallel")
	if len(parallel) != 2 || parallel["left"] == nil || parallel["right"] == nil {
		t.Fatalf("parallel claims = %+v", parallel)
	}
	complete(t, s, parallel["left"], ok)
	wantState(t, st, ids["join"], store.JobPending)
	complete(t, s, parallel["right"], ok)
	join := claim(t, s, "join-worker", nil)
	if join == nil || join.Name != "join" {
		t.Fatalf("join claim = %+v", join)
	}
	complete(t, s, join, ok)
	if got := getRun(t, st, runID); got.State != store.RunSucceeded || got.FinishedAt <= run.FinishedAt {
		t.Fatalf("finished run = %+v", got)
	}
	if events := eventTypes(t, st, runID); count(events, "run.reopened") != 1 ||
		count(events, "job.retry_requested") != 1 || count(events, "run.finished") != 2 {
		t.Fatalf("events = %v", events)
	}
	attempts, err := st.ListJobAttempts(ctx, st.Reader(), build.ID)
	if err != nil || len(attempts) != 2 || attempts[0].State != store.JobSucceeded ||
		attempts[1].FailureKind != store.FailureExitCode || attempts[1].ExitCode == nil ||
		*attempts[1].ExitCode != 7 || attempts[1].Error != "compile failed" {
		t.Fatalf("attempts = %+v, %v", attempts, err)
	}
}

func TestRetryLeavesJoinSkippedUntilBothFailuresAreRetried(t *testing.T) {
	s, st, _ := newScheduler(t, 30*time.Second)
	runID, ids := dag(t, st, []string{"a", "b", "join", "end"}, map[string]spec{
		"join": {needs: []string{"a", "b"}}, "end": {needs: []string{"join"}},
	})
	roots := claimAll(t, s, "worker")
	complete(t, s, roots["a"], failed(store.FailureExitCode))
	complete(t, s, roots["b"], failed(store.FailureExitCode))
	skippedAt := getJob(t, st, ids["join"]).FinishedAt
	if _, err := s.Retry(t.Context(), ids["a"]); err != nil {
		t.Fatal(err)
	}
	if join := getJob(t, st, ids["join"]); join.State != store.JobSkipped || join.FinishedAt != skippedAt {
		t.Fatalf("blocked join changed: %+v", join)
	}
	wantState(t, st, ids["end"], store.JobSkipped)
	if _, err := s.Retry(t.Context(), ids["b"]); err != nil {
		t.Fatal(err)
	}
	wantState(t, st, ids["join"], store.JobPending)
	wantState(t, st, ids["end"], store.JobPending)
	if events := eventTypes(t, st, runID); count(events, "run.reopened") != 1 || count(events, "job.restored") != 2 {
		t.Fatalf("events = %v", events)
	}
}

func TestRetryRejectsIneligibleStatesAndCancelledRuns(t *testing.T) {
	s, st, _ := newScheduler(t, 30*time.Second)
	ctx := t.Context()
	runID, ids := dag(t, st, []string{"good", "bad", "live", "pending", "skipped", "queued"}, map[string]spec{
		"pending": {needs: []string{"live"}}, "skipped": {needs: []string{"bad"}},
	})
	complete(t, s, claim(t, s, "worker", nil), ok)
	complete(t, s, claim(t, s, "worker", nil), failed(store.FailureExitCode))
	live := claim(t, s, "worker", nil)
	for _, name := range []string{"good", "live", "pending", "skipped", "queued"} {
		if _, err := s.Retry(ctx, ids[name]); !errors.Is(err, ErrRetryConflict) {
			t.Errorf("retry %s = %v", name, err)
		}
	}
	if _, err := s.Retry(ctx, "unknown"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("retry unknown = %v", err)
	}
	if _, err := s.CancelRun(ctx, runID); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"bad", "queued"} {
		if _, err := s.Retry(ctx, ids[name]); !errors.Is(err, ErrRetryConflict) {
			t.Errorf("retry %s during cancellation = %v", name, err)
		}
	}
	complete(t, s, live, failed(store.FailureCancelled))
	if r := getRun(t, st, runID); r.State != store.RunFailed {
		t.Fatalf("run verdict = %s", r.State)
	}
	if _, err := s.Retry(ctx, ids["bad"]); !errors.Is(err, ErrRetryConflict) {
		t.Fatalf("retry in failed run after cancellation = %v", err)
	}
}

func TestRetryChecksPrerequisitesAndPipelineState(t *testing.T) {
	s, st, _ := newScheduler(t, 30*time.Second)
	ctx := t.Context()
	code := 4
	jobs := []store.Job{
		{ID: "need", Name: "need", State: store.JobFailed, Attempt: 1, ExitCode: &code},
		{ID: "blocked", Name: "blocked", State: store.JobFailed, Attempt: 1, ExitCode: &code},
	}
	if err := st.Tx(ctx, func(tx *sql.Tx) error {
		if err := st.CreateRun(ctx, tx, &store.Run{ID: "failed", State: store.RunFailed, PipelineYAML: "name: failed"},
			jobs, []store.JobDep{{JobID: "blocked", NeedsJobID: "need"}}); err != nil {
			return err
		}
		return st.CreateRun(ctx, tx, &store.Run{ID: "pending", State: store.RunPending, PipelineYAML: "name: pending"},
			[]store.Job{{ID: "invalid", Name: "invalid", State: store.JobFailed, Attempt: 1}}, nil)
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"blocked", "invalid"} {
		if _, err := s.Retry(ctx, id); !errors.Is(err, ErrRetryConflict) {
			t.Errorf("retry %s = %v", id, err)
		}
		wantState(t, st, id, store.JobFailed)
	}
}

func TestRetryClearsTimeoutDirective(t *testing.T) {
	s, st, _ := newScheduler(t, 30*time.Second)
	_, ids := dag(t, st, []string{"job"}, nil)
	first := claim(t, s, "worker", nil)
	if err := st.Tx(t.Context(), func(tx *sql.Tx) error {
		_, err := st.RequestJobCancel(t.Context(), tx, first.ID, store.CancelReasonTimeout)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	ended := complete(t, s, first, failed(store.FailureCancelled))
	if ended.FailureKind != store.FailureTimeout || ended.CancelReason != store.CancelReasonTimeout {
		t.Fatalf("timed out job = %+v", ended)
	}
	queued, err := s.Retry(t.Context(), ids["job"])
	if err != nil || queued.State != store.JobQueued || queued.CancelReason != "" || queued.CancelRequestedAt != 0 {
		t.Fatalf("retry after timeout = %+v, %v", queued, err)
	}
}

func TestRetryConcurrentAndPersistent(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "quarry.db")
	st, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	s := New(st, Config{})
	runID, ids := dag(t, st, []string{"build", "check"}, map[string]spec{"check": {needs: []string{"build"}}})
	first := claim(t, s, "first", nil)
	complete(t, s, first, failed(store.FailureExitCode))

	const requests = 12
	results := make(chan error, requests)
	var wg sync.WaitGroup
	for range requests {
		wg.Go(func() {
			_, err := s.Retry(ctx, ids["build"])
			results <- err
		})
	}
	wg.Wait()
	close(results)
	wins := 0
	for err := range results {
		switch {
		case err == nil:
			wins++
		case !errors.Is(err, ErrRetryConflict):
			t.Errorf("retry error = %v", err)
		}
	}
	if wins != 1 {
		t.Fatalf("retries accepted = %d", wins)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := getRun(t, reopened, runID); got.State != store.RunRunning || got.FinishedAt != 0 {
		t.Fatalf("reopened run = %+v", got)
	}
	wantState(t, reopened, ids["check"], store.JobPending)
	if events := eventTypes(t, reopened, runID); count(events, "job.retry_requested") != 1 {
		t.Fatalf("events = %v", events)
	}
	if next := claim(t, New(reopened, Config{}), "next", nil); next == nil ||
		next.ID != first.ID || next.Attempt != 2 || next.MaxAttempts != 2 {
		t.Fatalf("first claim after restart = %+v", next)
	}
}
