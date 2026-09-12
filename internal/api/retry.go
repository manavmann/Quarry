package api

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"

	"quarry/internal/scheduler"
	"quarry/internal/store"
)

var retryKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{8,128}$`)

func (s *Server) handleRetryJob(w http.ResponseWriter, r *http.Request) {
	if _, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 0)); err != nil {
		writeError(w, r, http.StatusBadRequest, "retry requires an empty request body")
		return
	}
	id := r.PathValue("id")
	if keys := r.Header.Values("Idempotency-Key"); len(keys) != 0 {
		if len(keys) != 1 || !retryKeyPattern.MatchString(keys[0]) {
			writeError(w, r, http.StatusBadRequest, "idempotency key must contain 8 to 128 letters, digits, dots, underscores, colons or hyphens")
			return
		}
		receipt, err := s.sched.RetryWithKey(r.Context(), id, keys[0], http.StatusAccepted, func(job *store.Job) ([]byte, error) {
			return json.Marshal(toJobJSON(job))
		})
		if err != nil {
			s.retryError(w, r, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(receipt.ResponseStatus)
		_, _ = w.Write(receipt.ResponseBody)
		return
	}
	job, err := s.sched.Retry(r.Context(), id)
	if err != nil {
		s.retryError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, toJobJSON(job))
}

func (s *Server) retryError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, scheduler.ErrRetryConflict), errors.Is(err, scheduler.ErrIdempotencyConflict):
		writeError(w, r, http.StatusConflict, err.Error())
	default:
		s.storeError(w, r, err, "job")
	}
}
