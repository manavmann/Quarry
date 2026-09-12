package scheduler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"quarry/internal/store"
)

const retryOperation = "job.retry"

// ErrIdempotencyConflict indicates that a key already represents a different retry.
var ErrIdempotencyConflict = errors.New("idempotency key already used for a different retry")

// RetryWithKey commits the retry and encoded response together. A replay
// returns the recorded response even after the job leaves the queue.
func (s *Scheduler) RetryWithKey(ctx context.Context, jobID, key string, responseStatus int, encode func(*store.Job) ([]byte, error)) (*store.IdempotencyRecord, error) {
	fingerprint := sha256.Sum256([]byte(retryOperation + "\x00" + jobID))
	var out *store.IdempotencyRecord
	var tr transitions
	err := s.st.Tx(ctx, func(tx *sql.Tx) error {
		receipt, err := s.st.GetIdempotencyRecord(ctx, tx, key, retryOperation)
		switch {
		case err == nil:
			if receipt.JobID != jobID || !bytes.Equal(receipt.Fingerprint, fingerprint[:]) {
				return ErrIdempotencyConflict
			}
			out = receipt
			return nil
		case !errors.Is(err, store.ErrNotFound):
			return err
		}
		job, err := s.retry(ctx, tx, jobID, &tr)
		if err != nil {
			return err
		}
		body, err := encode(job)
		if err != nil {
			return err
		}
		out = &store.IdempotencyRecord{
			Key: key, Operation: retryOperation, JobID: jobID, Fingerprint: fingerprint[:],
			ResponseStatus: responseStatus, ResponseBody: body,
		}
		return s.st.InsertIdempotencyRecord(ctx, tx, out)
	})
	if err != nil {
		return nil, err
	}
	tr.apply(s.m)
	return out, nil
}
