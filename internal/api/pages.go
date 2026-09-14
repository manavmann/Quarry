package api

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"quarry/internal/store"
)

const defaultPageSize = 50
const maxPageSize = 200

type cursor struct {
	Scope string `json:"scope"`
	store.PageKey
}

func scopeKey(parts ...string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(parts, "\x00"))))
}

func encodeCursor(scope string, key store.PageKey) string {
	body, _ := json.Marshal(cursor{Scope: scope, PageKey: key})
	return base64.RawURLEncoding.EncodeToString(body)
}

func readPage(w http.ResponseWriter, r *http.Request, scope string, tuple bool) (int, store.PageKey, bool) {
	limit := defaultPageSize
	query := r.URL.Query()
	if query.Has("limit") {
		n, err := strconv.Atoi(query.Get("limit"))
		if err != nil || n < 0 || n > maxPageSize {
			writeError(w, r, http.StatusBadRequest, "limit must be between 1 and 200")
			return 0, store.PageKey{}, false
		}
		if n != 0 {
			limit = n
		}
	}
	var key store.PageKey
	if raw := query.Get("cursor"); query.Has("cursor") {
		if len(raw) > 4096 || query.Has("after") {
			writeError(w, r, http.StatusBadRequest, "invalid cursor")
			return 0, key, false
		}
		data, err := base64.RawURLEncoding.Strict().DecodeString(raw)
		var decoded cursor
		if err != nil || json.Unmarshal(data, &decoded) != nil || decoded.Scope != scope ||
			decoded.Value < 0 || (decoded.ID != "") != tuple ||
			raw != encodeCursor(scope, decoded.PageKey) {
			writeError(w, r, http.StatusBadRequest, "invalid cursor for this collection")
			return 0, key, false
		}
		key = decoded.PageKey
	}
	return limit, key, true
}

func afterLegacy(w http.ResponseWriter, r *http.Request, key store.PageKey) (int64, bool) {
	if raw := r.URL.Query().Get("after"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 0 {
			writeError(w, r, http.StatusBadRequest, "after must be a non-negative integer")
			return 0, false
		}
		return n, true
	}
	return key.Value, true
}

type page[T any] struct {
	Items []T     `json:"items"`
	Next  *string `json:"next_cursor"`
	More  bool    `json:"has_more"`
}

func pageFrom[T, U any](rows []T, limit int, scope string, key func(T) store.PageKey, item func(T) U) page[U] {
	out := page[U]{Items: make([]U, 0, min(limit, len(rows))), More: len(rows) > limit}
	if out.More {
		rows = rows[:limit]
		next := encodeCursor(scope, key(rows[len(rows)-1]))
		out.Next = &next
	}
	for _, row := range rows {
		out.Items = append(out.Items, item(row))
	}
	return out
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	state, search := r.URL.Query().Get("state"), strings.TrimSpace(r.URL.Query().Get("q"))
	switch state {
	case "", store.RunPending, store.RunRunning, store.RunSucceeded, store.RunFailed, store.RunCancelled:
	default:
		writeError(w, r, http.StatusBadRequest, "invalid run state")
		return
	}
	if len(search) > 200 {
		writeError(w, r, http.StatusBadRequest, "search must be at most 200 bytes")
		return
	}
	scope := scopeKey("runs", state, search)
	limit, key, ok := readPage(w, r, scope, true)
	if !ok {
		return
	}
	rows, err := s.st.PageRuns(r.Context(), key, limit+1, state, search)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	result := pageFrom(rows, limit, scope, func(s store.RunSummary) store.PageKey {
		return store.PageKey{Value: s.CreatedAt, ID: s.ID}
	}, func(s store.RunSummary) runJSON {
		run := toRunJSON(&s.Run)
		run.JobCount = s.JobCount
		return run
	})
	writeJSON(w, http.StatusOK, struct {
		page[runJSON]
		Runs []runJSON `json:"runs"`
	}{result, result.Items})
}

func runJobsScope(id string) string { return scopeKey("run jobs", id) }

func jobPage(rows []store.Job, limit int, scope string) page[jobJSON] {
	return pageFrom(rows, limit, scope, func(j store.Job) store.PageKey {
		return store.PageKey{Value: j.Position, ID: j.ID}
	}, func(j store.Job) jobJSON { return toJobJSON(&j) })
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.st.GetRun(r.Context(), s.st.Reader(), id); err != nil {
		s.storeError(w, r, err, "run")
		return
	}
	s.listJobs(w, r, id, "", runJobsScope(id))
}

func (s *Server) handleRunnerJobs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.st.GetRunner(r.Context(), s.st.Reader(), id); err != nil {
		s.storeError(w, r, err, "runner")
		return
	}
	s.listJobs(w, r, "", id, scopeKey("runner jobs", id))
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request, runID, runnerID, scope string) {
	limit, key, ok := readPage(w, r, scope, true)
	if !ok {
		return
	}
	rows, err := s.st.PageJobs(r.Context(), runID, runnerID, key, limit+1)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, jobPage(rows, limit, scope))
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.st.GetRun(r.Context(), s.st.Reader(), id); err != nil {
		s.storeError(w, r, err, "run")
		return
	}
	scope := scopeKey("run events", id)
	limit, key, ok := readPage(w, r, scope, false)
	if !ok {
		return
	}
	after, ok := afterLegacy(w, r, key)
	if !ok {
		return
	}
	rows, err := s.st.ListEvents(r.Context(), s.st.Reader(), id, after, limit+1)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	result := pageFrom(rows, limit, scope, func(e store.Event) store.PageKey {
		return store.PageKey{Value: e.ID}
	}, func(e store.Event) eventJSON { return toEventJSON(&e) })
	writeJSON(w, http.StatusOK, struct {
		page[eventJSON]
		Events []eventJSON `json:"events"`
	}{result, result.Items})
}

func (s *Server) handleListJobAttempts(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.st.GetJob(r.Context(), s.st.Reader(), id); err != nil {
		s.storeError(w, r, err, "job")
		return
	}
	scope := scopeKey("attempts", id)
	limit, key, ok := readPage(w, r, scope, false)
	if !ok {
		return
	}
	rows, err := s.st.PageJobAttempts(r.Context(), s.st.Reader(), id, key.Value, limit+1)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	result := pageFrom(rows, limit, scope, func(a store.JobAttempt) store.PageKey {
		return store.PageKey{Value: int64(a.Attempt)}
	}, func(a store.JobAttempt) store.JobAttempt { return a })
	writeJSON(w, http.StatusOK, struct {
		page[store.JobAttempt]
		Attempts []store.JobAttempt `json:"attempts"`
	}{result, result.Items})
}

func (s *Server) handleListRunners(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	scope := scopeKey("runners", name)
	limit, key, ok := readPage(w, r, scope, true)
	if !ok {
		return
	}
	rows, err := s.st.PageRunners(r.Context(), key, limit+1, name)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	result := pageFrom(rows, limit, scope, func(s store.RunnerSummary) store.PageKey {
		return store.PageKey{Value: s.RegisteredAt, ID: s.ID}
	}, func(s store.RunnerSummary) runnerJSON {
		runner := toRunnerJSON(&s.Runner)
		runner.ActiveJobs = s.ActiveJobs
		return runner
	})
	writeJSON(w, http.StatusOK, struct {
		page[runnerJSON]
		Runners []runnerJSON `json:"runners"`
	}{result, result.Items})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	counts, err := s.st.StateCounts(r.Context())
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, counts)
}
