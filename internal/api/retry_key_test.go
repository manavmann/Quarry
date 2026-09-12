package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"quarry/internal/artifact/local"
	"quarry/internal/store"
)

func postRetryKey(ctx context.Context, srv *httptest.Server, jobID, key string) (int, string, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", srv.URL+"/api/jobs/"+jobID+"/retry", nil)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Idempotency-Key", key)
	resp, err := srv.Client().Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

func TestRetryKeyConcurrentReplayAcrossConnectionsAndRestart(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	path := filepath.Join(dir, "quarry.db")
	blobs, err := local.New(filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	open := func() (*httptest.Server, *store.Store) {
		st, err := store.Open(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(New(st, Config{APIToken: testToken, Artifacts: blobs}))
		t.Cleanup(func() {
			srv.Close()
			st.Close()
		})
		return srv, st
	}
	first, firstStore := open()
	job := claimRetryFixture(t, first)
	failRetryFixture(t, first, job.ID)
	other := claimRetryFixture(t, first)
	failRetryFixture(t, first, other.ID)
	second, secondStore := open()

	const key = "shared-retry-1"
	const requests = 12
	type response struct {
		status int
		body   string
		err    error
	}
	servers := []*httptest.Server{first, second}
	results := make(chan response, requests)
	var wg sync.WaitGroup
	for i := range requests {
		wg.Go(func() {
			status, body, err := postRetryKey(ctx, servers[i%len(servers)], job.ID, key)
			results <- response{status, body, err}
		})
	}
	wg.Wait()
	close(results)
	var original string
	for got := range results {
		if got.err != nil || got.status != http.StatusAccepted {
			t.Fatalf("retry returned %+v", got)
		}
		if original == "" {
			original = got.body
		} else if original != got.body {
			t.Fatalf("response changed: %q, want %q", got.body, original)
		}
	}
	var queued jobJSON
	if err := json.Unmarshal([]byte(original), &queued); err != nil || queued.State != store.JobQueued ||
		queued.Attempt != 1 || queued.MaxAttempts != job.MaxAttempts+1 {
		t.Fatalf("accepted response = %+v, %v", queued, err)
	}
	if status, _, err := postRetryKey(ctx, second, other.ID, key); err != nil || status != http.StatusConflict {
		t.Fatalf("same key for another job = %d, %v", status, err)
	}
	if status, _, err := postRetryKey(ctx, second, job.ID, "different-key"); err != nil || status != http.StatusConflict {
		t.Fatalf("distinct key bypassed eligibility: %d, %v", status, err)
	}

	var replacement claimedJSON
	do(t, first, "POST", "/api/runner/claim", `{"runner_id":"replacement","capacity":1}`, &replacement)
	if replacement.Job == nil || replacement.Job.ID != job.ID || replacement.Job.Attempt != 2 {
		t.Fatalf("replacement = %+v", replacement)
	}
	if resp := do(t, second, "POST", "/api/runner/jobs/"+job.ID+"/complete",
		`{"runner_id":"replacement","attempt":2,"status":"failed","failure_kind":"exit_code","exit_code":3}`, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("complete replacement: %d", resp.StatusCode)
	}
	for _, srv := range servers {
		srv.Close()
	}
	for _, st := range []*store.Store{firstStore, secondStore} {
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}
	restarted, database := open()
	if status, body, err := postRetryKey(ctx, restarted, job.ID, key); err != nil ||
		status != http.StatusAccepted || body != original {
		t.Fatalf("replay after restart = %d, %q, %v", status, body, err)
	}
	for id, attempt := range map[string]int{job.ID: 2, other.ID: 1} {
		current, err := database.GetJob(ctx, database.Reader(), id)
		if err != nil || current.State != store.JobFailed || current.Attempt != attempt {
			t.Fatalf("job %s after replay = %+v, %v", id, current, err)
		}
	}
	var receipts, retryEvents int
	if err := database.Reader().QueryRowContext(ctx, `SELECT count(*) FROM idempotency_records`).Scan(&receipts); err != nil || receipts != 1 {
		t.Fatalf("receipts = %d, %v", receipts, err)
	}
	if err := database.Reader().QueryRowContext(ctx, `SELECT count(*) FROM events WHERE type = 'job.retry_requested'`).Scan(&retryEvents); err != nil || retryEvents != 1 {
		t.Fatalf("retry events = %d, %v", retryEvents, err)
	}
}

func TestRetryKeyValidation(t *testing.T) {
	srv, _ := newTestServer(t)
	for _, key := range []string{"", "1234567", strings.Repeat("a", 129), "key space", "nonascii-é", "comma,key"} {
		if status, _, err := postRetryKey(t.Context(), srv, "missing", key); err != nil || status != http.StatusBadRequest {
			t.Errorf("invalid key %q = %d, %v", key, status, err)
		}
	}
	for _, key := range []string{"0123-a.B", strings.Repeat("a", 128), "retry:id_1"} {
		if status, _, err := postRetryKey(t.Context(), srv, "missing", key); err != nil || status != http.StatusNotFound {
			t.Errorf("valid key %q = %d, %v", key, status, err)
		}
	}
	req, err := http.NewRequest("POST", srv.URL+"/api/jobs/missing/retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Add("Idempotency-Key", "first-key")
	req.Header.Add("Idempotency-Key", "second-key")
	response, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadRequest {
		t.Errorf("repeated key header = %d", response.StatusCode)
	}
}
