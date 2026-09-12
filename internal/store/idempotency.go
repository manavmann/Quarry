package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// IdempotencyRecord preserves the response committed with a keyed mutation.
type IdempotencyRecord struct {
	Key            string
	Operation      string
	JobID          string
	Fingerprint    []byte
	ResponseStatus int
	ResponseBody   []byte
	CreatedAt      int64
}

// GetIdempotencyRecord looks up a key in its operation's namespace.
func (s *Store) GetIdempotencyRecord(ctx context.Context, q Querier, key, operation string) (*IdempotencyRecord, error) {
	row := IdempotencyRecord{Key: key, Operation: operation}
	err := q.QueryRowContext(ctx, `SELECT job_id, fingerprint, response_status, response_body, created_at
		FROM idempotency_records WHERE key = ? AND operation = ?`, key, operation).
		Scan(&row.JobID, &row.Fingerprint, &row.ResponseStatus, &row.ResponseBody, &row.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: read idempotency record: %w", err)
	}
	return &row, nil
}

// InsertIdempotencyRecord adds a response in the mutation's transaction.
func (s *Store) InsertIdempotencyRecord(ctx context.Context, tx *sql.Tx, row *IdempotencyRecord) error {
	row.CreatedAt = s.now()
	_, err := tx.ExecContext(ctx,
		`INSERT INTO idempotency_records (key, operation, job_id, fingerprint, response_status, response_body, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`, row.Key, row.Operation, row.JobID, row.Fingerprint,
		row.ResponseStatus, row.ResponseBody, row.CreatedAt)
	if err != nil {
		return fmt.Errorf("store: insert idempotency record: %w", err)
	}
	return nil
}
