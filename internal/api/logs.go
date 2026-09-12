package api

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"

	"quarry/internal/scheduler"
	"quarry/internal/store"
)

// Log endpoints (docs/protocol.md): runners ship chunks to
// POST /api/runner/jobs/{id}/logs and clients page through them with
// GET /api/jobs/{id}/logs?after=. Chunk bytes travel base64-encoded in
// JSON ([]byte's default encoding).

// MaxLogBodyBytes bounds one log POST. The shipper sends at most 512 KiB
// of chunk data per request, which base64 grows by a third.
const MaxLogBodyBytes = 1 << 20

type logChunkJSON struct {
	Seq  int64  `json:"seq"`
	Data []byte `json:"data"`
}

type logsRequest struct {
	RunnerID string         `json:"runner_id"`
	Attempt  int            `json:"attempt"`
	Chunks   []logChunkJSON `json:"chunks"`
}

type logsResponse struct {
	page[logChunkJSON]
	Complete  bool           `json:"complete"`
	Truncated bool           `json:"truncated"`
	Attempt   int            `json:"attempt"`
	Chunks    []logChunkJSON `json:"chunks"`
	// Next is the cursor to pass as after= to read what follows: the last
	// seq returned, or the after= that was asked for when nothing was.
	Next int64 `json:"next"`
}

// handleAppendLogs ingests one batch for an attempt. 204 on success
// (including a redelivered batch), 409 when the attempt is not the running
// one, 404 unknown job, 400 bad body or seq < 1.
func (s *Server) handleAppendLogs(w http.ResponseWriter, r *http.Request) {
	var req logsRequest
	if !s.decodeBody(w, r, &req, MaxLogBodyBytes) {
		return
	}
	if req.RunnerID == "" || req.Attempt <= 0 {
		writeError(w, r, http.StatusBadRequest, "runner_id and a positive attempt are required")
		return
	}
	chunks := make([]store.LogChunk, 0, len(req.Chunks))
	for _, c := range req.Chunks {
		chunks = append(chunks, store.LogChunk{Seq: c.Seq, Data: c.Data})
	}
	err := s.sched.AppendLogs(r.Context(), r.PathValue("id"), req.Attempt, chunks)
	switch {
	case errors.Is(err, scheduler.ErrFenced):
		writeError(w, r, http.StatusConflict, "attempt is not the running attempt")
	case errors.Is(err, store.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "job not found")
	case err != nil && isBadResult(err):
		writeError(w, r, http.StatusBadRequest, err.Error())
	case err != nil:
		s.internalError(w, r, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// handleGetLogs returns the chunks of one attempt with seq > after, in seq
// order. attempt= defaults to the job's current attempt.
func (s *Server) handleGetLogs(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	id := r.PathValue("id")
	job, err := s.st.GetJob(ctx, s.st.Reader(), id)
	if err != nil {
		s.storeError(w, r, err, "job")
		return
	}
	attempt := job.Attempt
	if raw := r.URL.Query().Get("attempt"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeError(w, r, http.StatusBadRequest, "attempt must be a positive integer")
			return
		}
		attempt = n
	}
	scope := scopeKey("logs", id, strconv.Itoa(attempt))
	limit, key, ok := readPage(w, r, scope, false)
	if !ok {
		return
	}
	after, ok := afterLegacy(w, r, key)
	if !ok {
		return
	}
	var chunks []store.LogChunk
	var closed, truncated bool
	err = s.st.Tx(ctx, func(tx *sql.Tx) error {
		current, err := s.st.GetJob(ctx, tx, id)
		if err != nil {
			return err
		}
		closed = attempt < current.Attempt || (attempt > 0 && attempt == current.Attempt && current.State != store.JobRunning) ||
			current.State == store.JobCancelled || current.State == store.JobSkipped
		chunks, err = s.st.ListLogChunks(ctx, tx, id, attempt, after, limit+1)
		if err != nil {
			return err
		}
		truncated, err = s.st.HasJobEvent(ctx, tx, current.RunID, id, scheduler.EventLogsTruncated, attempt)
		return err
	})
	if err != nil {
		s.storeError(w, r, err, "job")
		return
	}
	// Keep the next missing sequence visible to cursor clients while the
	// attempt is open. Once closed, there can be no late writes to its gaps.
	if !closed && !r.URL.Query().Has("after") {
		for i, chunk := range chunks {
			if chunk.Seq != after+int64(i)+1 {
				chunks = chunks[:i]
				break
			}
		}
	}
	result := pageFrom(chunks, limit, scope, func(c store.LogChunk) store.PageKey {
		return store.PageKey{Value: c.Seq}
	}, func(c store.LogChunk) logChunkJSON { return logChunkJSON{Seq: c.Seq, Data: c.Data} })
	next := after
	if len(result.Items) > 0 {
		next = result.Items[len(result.Items)-1].Seq
	}
	token := encodeCursor(scope, store.PageKey{Value: next})
	result.Next = &token
	writeJSON(w, http.StatusOK, logsResponse{
		page: result, Attempt: attempt, Chunks: result.Items, Next: next,
		Complete: closed && !result.More, Truncated: truncated,
	})
}
