package store

import (
	"context"
	"database/sql"
	"fmt"
)

// HasRunCancelRequest reports whether a user cancelled a run. A cancelled
// run can finish in the failed state if a job failed before cancellation.
func (s *Store) HasRunCancelRequest(ctx context.Context, q Querier, runID string) (bool, error) {
	var cancelled bool
	err := q.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM events WHERE run_id = ? AND type = 'run.cancel_requested'
	)`, runID).Scan(&cancelled)
	if err != nil {
		return false, fmt.Errorf("store: check cancellation for run %s: %w", runID, err)
	}
	return cancelled, nil
}

// RetryFailedJob queues a failed attempt with all prerequisite jobs succeeded.
// The last attempt number stays in place until a runner claims the job.
func (s *Store) RetryFailedJob(ctx context.Context, tx *sql.Tx, jobID string, attempt int) (bool, error) {
	res, err := tx.ExecContext(ctx, `
		UPDATE jobs SET state = 'queued', max_attempts = max_attempts + 1,
		    runner_id = NULL, lease_expires_at = NULL, last_heartbeat_at = NULL, failure_kind = NULL, exit_code = NULL,
		    error = NULL, queued_at = ?, started_at = NULL, finished_at = NULL,
		    cancel_requested_at = NULL, cancel_reason = NULL
		WHERE id = ? AND state = 'failed' AND attempt = ?
		  AND NOT EXISTS (
		      SELECT 1 FROM job_deps JOIN jobs AS need ON need.id = job_deps.needs_job_id
		      WHERE job_deps.job_id = jobs.id AND need.state <> 'succeeded'
		  )
	`, s.now(), jobID, attempt)
	if err != nil {
		return false, fmt.Errorf("store: retry failed job %s: %w", jobID, err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// ReopenFailedRun clears completion while retaining the original start time.
func (s *Store) ReopenFailedRun(ctx context.Context, tx *sql.Tx, runID string) error {
	var reopened string
	err := tx.QueryRowContext(ctx, `
		UPDATE runs SET state = 'running', finished_at = NULL WHERE id = ? AND state = 'failed'
		RETURNING id
	`, runID).Scan(&reopened)
	if err != nil {
		return fmt.Errorf("store: reopen failed run %s: %w", runID, err)
	}
	return nil
}

// RestoreSkippedJob returns a skipped descendant to dependency evaluation.
func (s *Store) RestoreSkippedJob(ctx context.Context, tx *sql.Tx, jobID string) error {
	var restored string
	err := tx.QueryRowContext(ctx, `
		UPDATE jobs SET state = 'pending', finished_at = NULL WHERE id = ? AND state = 'skipped'
		RETURNING id
	`, jobID).Scan(&restored)
	if err != nil {
		return fmt.Errorf("store: restore skipped job %s: %w", jobID, err)
	}
	return nil
}
