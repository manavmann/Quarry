package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"

	"quarry/internal/store"
)

// ErrRetryConflict indicates that the job or its pipeline cannot be retried.
var ErrRetryConflict = errors.New("job is not eligible for retry")

// Retry queues a failed job and restores any unblocked descendants in one
// transaction. Metrics reflect the transition only after it commits.
func (s *Scheduler) Retry(ctx context.Context, jobID string) (*store.Job, error) {
	var out *store.Job
	var tr transitions
	err := s.st.Tx(ctx, func(tx *sql.Tx) error {
		var err error
		out, err = s.retry(ctx, tx, jobID, &tr)
		return err
	})
	if err != nil {
		return nil, err
	}
	tr.apply(s.m)
	return out, nil
}

func (s *Scheduler) retry(ctx context.Context, tx *sql.Tx, jobID string, tr *transitions) (*store.Job, error) {
	job, err := s.st.GetJob(ctx, tx, jobID)
	if err != nil {
		return nil, err
	}
	if job.State != store.JobFailed {
		return nil, fmt.Errorf("%w: job is %s", ErrRetryConflict, job.State)
	}
	if job.CancelReason == store.CancelReasonUser || job.FailureKind == store.FailureCancelled {
		return nil, fmt.Errorf("%w: job was cancelled", ErrRetryConflict)
	}
	if job.Attempt <= 0 || job.MaxAttempts == math.MaxInt {
		return nil, fmt.Errorf("%w: no valid additional attempt", ErrRetryConflict)
	}
	run, err := s.st.GetRun(ctx, tx, job.RunID)
	if err != nil {
		return nil, err
	}
	if run.State != store.RunFailed && run.State != store.RunRunning {
		return nil, fmt.Errorf("%w: pipeline run is %s", ErrRetryConflict, run.State)
	}
	cancelled, err := s.st.HasRunCancelRequest(ctx, tx, run.ID)
	if err != nil {
		return nil, err
	}
	if cancelled {
		return nil, fmt.Errorf("%w: pipeline run was cancelled", ErrRetryConflict)
	}
	queued, err := s.st.RetryFailedJob(ctx, tx, jobID, job.Attempt)
	if err != nil {
		return nil, err
	}
	if !queued {
		return nil, fmt.Errorf("%w: job dependencies are not satisfied", ErrRetryConflict)
	}
	tr.enter(store.JobQueued)
	if err := s.event(ctx, tx, run.ID, jobID, "job.retry_requested", map[string]any{
		"previous_attempt": job.Attempt, "failure_kind": job.FailureKind,
	}); err != nil {
		return nil, err
	}
	if run.State == store.RunFailed {
		if err := s.st.ReopenFailedRun(ctx, tx, run.ID); err != nil {
			return nil, err
		}
		if err := s.event(ctx, tx, run.ID, "", "run.reopened", map[string]any{"job_id": jobID}); err != nil {
			return nil, err
		}
	}
	if err := s.restoreRetryDescendants(ctx, tx, job, tr); err != nil {
		return nil, err
	}
	if err := s.advance(ctx, tx, run.ID, tr); err != nil {
		return nil, err
	}
	return s.st.GetJob(ctx, tx, jobID)
}

// Walk outward from the retried job. A join still blocked by a skipped
// prerequisite is reconsidered when that prerequisite is restored.
func (s *Scheduler) restoreRetryDescendants(ctx context.Context, tx *sql.Tx, job *store.Job, tr *transitions) error {
	jobs, err := s.st.ListJobs(ctx, tx, job.RunID)
	if err != nil {
		return err
	}
	deps, err := s.st.ListJobDeps(ctx, tx, job.RunID)
	if err != nil {
		return err
	}
	state := make(map[string]string, len(jobs))
	for _, j := range jobs {
		state[j.ID] = j.State
	}
	needs, dependents := make(map[string][]string), make(map[string][]string)
	for _, dep := range deps {
		needs[dep.JobID] = append(needs[dep.JobID], dep.NeedsJobID)
		dependents[dep.NeedsJobID] = append(dependents[dep.NeedsJobID], dep.JobID)
	}
	queue := []string{job.ID}
	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]
		for _, child := range dependents[parent] {
			if state[child] != store.JobSkipped || slices.ContainsFunc(needs[child], func(need string) bool {
				return blocksDependency(state[need])
			}) {
				continue
			}
			if err := s.st.RestoreSkippedJob(ctx, tx, child); err != nil {
				return err
			}
			state[child] = store.JobPending
			tr.enter(store.JobPending)
			if err := s.event(ctx, tx, job.RunID, child, "job.restored", nil); err != nil {
				return err
			}
			queue = append(queue, child)
		}
	}
	return nil
}

func blocksDependency(state string) bool {
	return state == store.JobFailed || state == store.JobCancelled || state == store.JobSkipped
}
