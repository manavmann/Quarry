package store

import (
	"context"
	"database/sql"
)

type rowScanner interface{ Scan(...any) error }

type PageKey struct {
	Value int64
	ID    string
}

type RunSummary struct {
	Run
	JobCount int
}

type RunnerSummary struct {
	Runner
	ActiveJobs int
}

func scanPage[T any](rows *sql.Rows, err error, scan func(rowScanner) (*T, error)) ([]T, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []T{}
	for rows.Next() {
		row, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *row)
	}
	return out, rows.Err()
}

func (s *Store) PageRuns(ctx context.Context, after PageKey, limit int, state, search string) ([]RunSummary, error) {
	query := `SELECT ` + runCols + `, (SELECT count(*) FROM jobs WHERE run_id = runs.id)
		FROM runs WHERE 1=1`
	args := []any{}
	if after.ID != "" {
		query += ` AND (created_at, id) < (?, ?)`
		args = append(args, after.Value, after.ID)
	}
	if state != "" {
		query += ` AND state = ?`
		args = append(args, state)
	}
	if search != "" {
		query += ` AND instr(lower(id || ' ' || coalesce(ref,'') || ' ' ||
			coalesce(commit_sha,'') || ' ' || pipeline_yaml), lower(?)) > 0`
		args = append(args, search)
	}
	rows, err := s.db.QueryContext(ctx, query+` ORDER BY created_at DESC, id DESC LIMIT ?`, append(args, limit)...)
	return scanPage(rows, err, func(row rowScanner) (*RunSummary, error) {
		var out RunSummary
		run, err := scanRun(row, &out.JobCount)
		if err == nil {
			out.Run = *run
		}
		return &out, err
	})
}

func (s *Store) PageJobs(ctx context.Context, runID, runnerID string, after PageKey, limit int) ([]Job, error) {
	query := `SELECT ` + jobCols + ` FROM jobs WHERE run_id = ?`
	args := []any{runID}
	if runnerID != "" {
		query = `SELECT ` + jobCols + ` FROM jobs WHERE runner_id = ? AND state = 'running'`
		args = []any{runnerID}
	}
	if after.ID != "" {
		query += ` AND (position, id) > (?, ?)`
		args = append(args, after.Value, after.ID)
	}
	rows, err := s.db.QueryContext(ctx, query+` ORDER BY position, id LIMIT ?`, append(args, limit)...)
	return scanPage(rows, err, func(row rowScanner) (*Job, error) { return scanJob(row) })
}

func (s *Store) PageRunners(ctx context.Context, after PageKey, limit int, name string) ([]RunnerSummary, error) {
	query := `SELECT ` + runnerCols + `, (SELECT count(*) FROM jobs WHERE runner_id = runners.id AND state = 'running') FROM runners WHERE 1=1`
	args := []any{}
	if name != "" {
		query += ` AND name = ?`
		args = append(args, name)
	}
	if after.ID != "" {
		query += ` AND (registered_at, id) > (?, ?)`
		args = append(args, after.Value, after.ID)
	}
	rows, err := s.db.QueryContext(ctx, query+` ORDER BY registered_at, id LIMIT ?`, append(args, limit)...)
	return scanPage(rows, err, func(row rowScanner) (*RunnerSummary, error) {
		var out RunnerSummary
		runner, err := scanRunner(row, &out.ActiveJobs)
		if err == nil {
			out.Runner = *runner
		}
		return &out, err
	})
}

func (s *Store) RunJobCount(ctx context.Context, runID string) (int, error) {
	var count int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM jobs WHERE run_id = ?`, runID).Scan(&count)
	return count, err
}
