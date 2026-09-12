package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"quarry/internal/store"
)

const retryPipeline = `jobs: [{name: compile, image: alpine, steps: ["false"]}]`

func claimRetryFixture(t *testing.T, srv *httptest.Server) jobJSON {
	t.Helper()
	if resp := do(t, srv, "POST", "/api/runs", retryPipeline, nil); resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit = %d", resp.StatusCode)
	}
	var claimed claimedJSON
	if resp := do(t, srv, "POST", "/api/runner/claim", `{"runner_id":"first","capacity":1}`, &claimed); resp.StatusCode != http.StatusOK {
		t.Fatalf("claim = %d", resp.StatusCode)
	}
	if claimed.Job == nil {
		t.Fatal("claim did not return a job")
	}
	return claimed.Job.jobJSON
}

func failRetryFixture(t *testing.T, srv *httptest.Server, jobID string) {
	t.Helper()
	if resp := do(t, srv, "POST", "/api/runner/jobs/"+jobID+"/complete",
		`{"runner_id":"first","attempt":1,"status":"failed","failure_kind":"exit_code","exit_code":3}`, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("complete = %d", resp.StatusCode)
	}
}

func TestRetryKeepsAttemptLogsAndArtifacts(t *testing.T) {
	srv, _ := newTestServer(t)
	job := claimRetryFixture(t, srv)
	jobPath := "/api/jobs/" + job.ID
	workerPath := "/api/runner/jobs/" + job.ID
	const log = `{"runner_id":"first","attempt":1,"chunks":[{"seq":1,"data":"b2xkIGxvZw=="}]}`
	if resp := do(t, srv, "POST", workerPath+"/logs", log, nil); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("append logs = %d", resp.StatusCode)
	}
	if resp := upload(t, srv, job.ID, 1, "report.txt", "old report", 10, nil); resp.StatusCode != http.StatusCreated {
		t.Fatalf("upload = %d", resp.StatusCode)
	}
	failRetryFixture(t, srv, job.ID)

	var queued jobJSON
	if resp := do(t, srv, "POST", jobPath+"/retry", "", &queued); resp.StatusCode != http.StatusAccepted ||
		queued.ID != job.ID || queued.Attempt != 1 || queued.State != store.JobQueued {
		t.Fatalf("retry = %d, %+v", resp.StatusCode, queued)
	}
	if resp := do(t, srv, "POST", jobPath+"/retry", "", nil); resp.StatusCode != http.StatusConflict {
		t.Fatalf("second retry = %d", resp.StatusCode)
	}
	var next claimedJSON
	do(t, srv, "POST", "/api/runner/claim", `{"runner_id":"replacement","capacity":1}`, &next)
	if next.Job == nil || next.Job.ID != job.ID || next.Job.Attempt != 2 {
		t.Fatalf("replacement = %+v", next)
	}
	if resp := do(t, srv, "POST", workerPath+"/logs", log, nil); resp.StatusCode != http.StatusConflict {
		t.Fatalf("stale logs = %d", resp.StatusCode)
	}
	if resp := upload(t, srv, job.ID, 1, "report.txt", "stale", 5, nil); resp.StatusCode != http.StatusConflict {
		t.Fatalf("stale artifact = %d", resp.StatusCode)
	}
	var attempts struct {
		Attempts []store.JobAttempt `json:"attempts"`
	}
	do(t, srv, "GET", jobPath+"/attempts", "", &attempts)
	if got := attempts.Attempts; len(got) != 2 || got[0].State != store.JobRunning || got[0].RunnerID != "replacement" ||
		got[1].State != store.JobFailed || got[1].ExitCode == nil || *got[1].ExitCode != 3 {
		t.Fatalf("attempt history = %+v", got)
	}
	var logs logsResponse
	do(t, srv, "GET", jobPath+"/logs?attempt=1", "", &logs)
	if len(logs.Chunks) != 1 || string(logs.Chunks[0].Data) != "old log" {
		t.Fatalf("old logs = %+v", logs)
	}
	resp := do(t, srv, "GET", jobPath+"/artifacts/report.txt?attempt=1", "", nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get("ETag") != `"`+sum("old report")+`"` {
		t.Fatalf("old artifact = %d, %s", resp.StatusCode, resp.Header.Get("ETag"))
	}
}

func TestRetryValidatesRequest(t *testing.T) {
	srv, _ := newTestServer(t)
	job := claimRetryFixture(t, srv)
	failRetryFixture(t, srv, job.ID)
	path := "/api/jobs/" + job.ID + "/retry"

	req, err := http.NewRequest("POST", srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("without credentials = %d", resp.StatusCode)
	}
	if resp := do(t, srv, "POST", path, `{}`, nil); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("with a body = %d", resp.StatusCode)
	}
	if resp := do(t, srv, "POST", "/api/jobs/missing/retry", "", nil); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown job = %d", resp.StatusCode)
	}
	if resp := do(t, srv, "POST", path, "", nil); resp.StatusCode != http.StatusAccepted {
		t.Errorf("valid retry after rejected requests = %d", resp.StatusCode)
	}
}
