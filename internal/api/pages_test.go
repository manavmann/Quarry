package api

import (
	"database/sql"
	"net/http"
	"net/url"
	"testing"

	"quarry/internal/store"
)

func TestRunPageKeepsTieOrderDuringInserts(t *testing.T) {
	srv, st := newTestServer(t)
	put := func(id string, at int64) {
		t.Helper()
		err := st.Tx(t.Context(), func(tx *sql.Tx) error {
			return st.CreateRun(t.Context(), tx, &store.Run{
				ID: id, CreatedAt: at, PipelineYAML: "name: release", State: store.RunFailed,
			}, nil, []store.JobDep{})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"a", "b", "c"} {
		put(id, 100)
	}
	put("older", 50)
	var first, second struct {
		Items []runJSON `json:"items"`
		Runs  []runJSON `json:"runs"`
		Next  string    `json:"next_cursor"`
		More  bool      `json:"has_more"`
	}
	path := "/api/runs?limit=2&state=failed&q=release"
	do(t, srv, "GET", path, "", &first)
	if len(first.Items) != 2 || len(first.Runs) != 2 || first.Items[0].ID != "c" || first.Items[1].ID != "b" || !first.More || first.Next == "" {
		t.Fatalf("first page: %+v", first)
	}
	inserted := make(chan struct{})
	go func() {
		defer close(inserted)
		for _, id := range []string{"newer", "newest"} {
			if err := st.Tx(t.Context(), func(tx *sql.Tx) error {
				return st.CreateRun(t.Context(), tx, &store.Run{ID: id, CreatedAt: 101, PipelineYAML: "name: release", State: store.RunFailed}, nil, nil)
			}); err != nil {
				t.Error(err)
			}
		}
	}()
	do(t, srv, "GET", path+"&cursor="+url.QueryEscape(first.Next), "", &second)
	<-inserted
	if second.More || second.Next != "" || len(second.Items) != 2 || second.Items[0].ID != "a" || second.Items[1].ID != "older" {
		t.Fatalf("second page: %+v", second)
	}
	for _, bad := range []string{"/api/runs?limit=201", "/api/runs?cursor=bogus",
		"/api/runs?cursor=" + url.QueryEscape(first.Next), "/api/runners?cursor=" + url.QueryEscape(first.Next)} {
		if resp := do(t, srv, "GET", bad, "", nil); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("bad page %s returned %d", bad, resp.StatusCode)
		}
	}
	var empty struct {
		Items []runJSON `json:"items"`
		More  bool      `json:"has_more"`
	}
	do(t, srv, "GET", "/api/runs?state=cancelled", "", &empty)
	if empty.Items == nil || len(empty.Items) != 0 || empty.More {
		t.Fatalf("empty page: %+v", empty)
	}
}

func TestLogCursorFollowsLateChunksAndBindsAttempt(t *testing.T) {
	srv, _ := newTestServer(t)
	j := claimRetryFixture(t, srv)
	logs := "/api/jobs/" + j.ID + "/logs"
	worker := "/api/runner/jobs/" + j.ID + "/logs"
	do(t, srv, "POST", worker, `{"runner_id":"first","attempt":1,"chunks":[{"seq":2,"data":"Yg=="}]}`, nil)
	var first, one, two, last logsResponse
	do(t, srv, "GET", logs+"?attempt=1&limit=1", "", &first)
	if len(first.Items) != 0 || first.page.Next == nil || first.Complete {
		t.Fatalf("page before gap filled: %+v", first)
	}
	do(t, srv, "POST", worker, `{"runner_id":"first","attempt":1,"chunks":[{"seq":1,"data":"YQ=="}]}`, nil)
	do(t, srv, "GET", logs+"?attempt=1&limit=1&cursor="+url.QueryEscape(*first.page.Next), "", &one)
	if len(one.Items) != 1 || one.Items[0].Seq != 1 || !one.More {
		t.Fatalf("first chunk: %+v", one)
	}
	do(t, srv, "GET", logs+"?attempt=1&limit=1&cursor="+url.QueryEscape(*one.page.Next), "", &two)
	if len(two.Items) != 1 || two.Items[0].Seq != 2 || two.More || two.Complete {
		t.Fatalf("second chunk: %+v", two)
	}
	failRetryFixture(t, srv, j.ID)
	do(t, srv, "GET", logs+"?attempt=1&cursor="+url.QueryEscape(*two.page.Next), "", &last)
	if len(last.Items) != 0 || !last.Complete {
		t.Fatalf("drained log: %+v", last)
	}
	do(t, srv, "POST", "/api/jobs/"+j.ID+"/retry", "", nil)
	do(t, srv, "POST", "/api/runner/claim", `{"runner_id":"second","capacity":1}`, nil)
	if resp := do(t, srv, "GET", logs+"?attempt=2&cursor="+url.QueryEscape(*two.page.Next), "", nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("wrong-attempt cursor returned %d", resp.StatusCode)
	}
}

func TestSubmittedGitSourceIsPersistedAndSearchable(t *testing.T) {
	srv, _ := newTestServer(t)
	const sha = "0123456789abcdef0123456789abcdef01234567"
	var created runDetailJSON
	path := "/api/runs?ref=refs%2Fheads%2Frelease-4&commit_sha=" + sha
	if resp := do(t, srv, "POST", path, validYAML, &created); resp.StatusCode != http.StatusCreated {
		t.Fatalf("submit status = %d", resp.StatusCode)
	}
	if created.Run.Ref != "refs/heads/release-4" || created.Run.CommitSHA != sha {
		t.Fatalf("submitted metadata = %+v", created.Run)
	}
	var page struct {
		Items []runJSON `json:"items"`
	}
	do(t, srv, "GET", "/api/runs?q=refs%2Fheads%2Frelease-4", "", &page)
	if len(page.Items) != 1 || page.Items[0].ID != created.Run.ID || page.Items[0].JobCount != len(created.Jobs) {
		t.Fatalf("matching page = %+v", page.Items)
	}
	for _, url := range []string{"/api/runs?ref=line%0Abreak", "/api/runs?commit_sha=deadbeef"} {
		if resp := do(t, srv, "POST", url, validYAML, nil); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("invalid metadata accepted: %s", url)
		}
	}
}
