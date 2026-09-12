package store

import (
	"context"
	"database/sql"
	"fmt"
)

// JobAttempt describes an execution independently of the job's current state.
type JobAttempt struct {
	Attempt     int    `json:"attempt"`
	State       string `json:"state"`
	RunnerID    string `json:"runner_id,omitempty"`
	StartedAt   int64  `json:"started_at,omitempty"`
	FinishedAt  int64  `json:"finished_at,omitempty"`
	FailureKind string `json:"failure_kind,omitempty"`
	ExitCode    *int   `json:"exit_code,omitempty"`
	Error       string `json:"error,omitempty"`
}

// archiveAttempt saves the running row before a terminal transition clears
// or replaces its metadata. The caller updates the job in the same transaction.
func archiveAttempt(ctx context.Context, tx *sql.Tx, jobID string, attempt int, state, failureKind string, exitCode *int, errMsg string, now int64) (bool, error) {
	res, err := tx.ExecContext(ctx,
		`INSERT INTO job_attempts (job_id, attempt, state, runner_id, started_at, finished_at, failure_kind, exit_code, error)
		 SELECT id, attempt, ?, runner_id, started_at, ?, ?, ?, ?
		 FROM jobs WHERE id = ? AND attempt = ? AND state = ?`,
		state, now, nullStr(failureKind), exitCode, nullStr(errMsg), jobID, attempt, JobRunning)
	if err != nil {
		return false, fmt.Errorf("store: archive attempt for %s: %w", jobID, err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// ListJobAttempts returns the executing and archived attempts, newest first.
func (s *Store) ListJobAttempts(ctx context.Context, q Querier, jobID string) ([]JobAttempt, error) {
	return s.PageJobAttempts(ctx, q, jobID, 0, -1)
}

// PageJobAttempts returns a bounded page below the supplied attempt number.
func (s *Store) PageJobAttempts(ctx context.Context, q Querier, jobID string, before int64, limit int) ([]JobAttempt, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT attempt, state, runner_id, started_at, finished_at, failure_kind, exit_code, error
		FROM job_attempts WHERE job_id = ? AND (? = 0 OR attempt < ?)
		UNION ALL
		SELECT attempt, state, runner_id, started_at, NULL, NULL, NULL, NULL
		FROM jobs WHERE id = ? AND state = ? AND attempt > 0 AND (? = 0 OR attempt < ?)
		ORDER BY attempt DESC LIMIT ?`, jobID, before, before, jobID, JobRunning, before, before, limit)
	if err != nil {
		return nil, fmt.Errorf("store: list attempts for %s: %w", jobID, err)
	}
	defer rows.Close()
	out := make([]JobAttempt, 0)
	for rows.Next() {
		var a JobAttempt
		var runner, kind, msg sql.NullString
		var started, finished sql.NullInt64
		if err := rows.Scan(&a.Attempt, &a.State, &runner, &started, &finished, &kind, &a.ExitCode, &msg); err != nil {
			return nil, fmt.Errorf("store: scan attempt for %s: %w", jobID, err)
		}
		a.RunnerID, a.FailureKind, a.Error = runner.String, kind.String, msg.String
		a.StartedAt, a.FinishedAt = started.Int64, finished.Int64
		out = append(out, a)
	}
	return out, rows.Err()
}
