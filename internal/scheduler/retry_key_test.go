package scheduler

import (
	"database/sql"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"quarry/internal/store"
)

func TestRetryKeyRollsBackStateWhenReceiptCannotBeWritten(t *testing.T) {
	s, st, _ := newScheduler(t, 30*time.Second)
	ctx := t.Context()
	runID, ids := dag(t, st, []string{"root", "child"}, map[string]spec{"child": {needs: []string{"root"}}})
	rootID := ids["root"]
	complete(t, s, claim(t, s, "worker", nil), failed(store.FailureExitCode))
	if err := st.Tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `CREATE TRIGGER refuse_receipt BEFORE INSERT ON idempotency_records
			BEGIN SELECT RAISE(ABORT, 'receipt write failed'); END`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	encode := func(job *store.Job) ([]byte, error) { return []byte(job.State), nil }
	const key = "rollback-key"
	if _, err := s.RetryWithKey(ctx, rootID, key, http.StatusAccepted, encode); err == nil || !strings.Contains(err.Error(), "receipt write failed") {
		t.Fatalf("rolled back retry = %v", err)
	}
	wantState(t, st, rootID, store.JobFailed)
	wantState(t, st, ids["child"], store.JobSkipped)
	if got := getRun(t, st, runID).State; got != store.RunFailed {
		t.Fatalf("run state = %s", got)
	}
	if events := eventTypes(t, st, runID); count(events, "job.retry_requested") != 0 {
		t.Fatalf("audit after rollback = %v", events)
	}
	if got := jobsTotal(s, store.JobQueued); got != 0 {
		t.Fatalf("queued metric after rollback = %v", got)
	}
	if _, err := st.GetIdempotencyRecord(ctx, st.Reader(), key, retryOperation); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("receipt lookup = %v", err)
	}
	if err := st.Tx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DROP TRIGGER refuse_receipt")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	out, err := s.RetryWithKey(ctx, rootID, key, http.StatusAccepted, encode)
	if err != nil || out.ResponseStatus != http.StatusAccepted || string(out.ResponseBody) != store.JobQueued {
		t.Fatalf("retry after rollback = %+v, %v", out, err)
	}
}
