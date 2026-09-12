package api

import (
	"errors"
	"io"
	"net/http"

	"quarry/internal/scheduler"
)

func (s *Server) handleRetryJob(w http.ResponseWriter, r *http.Request) {
	if _, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 0)); err != nil {
		writeError(w, r, http.StatusBadRequest, "retry requires an empty request body")
		return
	}
	job, err := s.sched.Retry(r.Context(), r.PathValue("id"))
	switch {
	case errors.Is(err, scheduler.ErrRetryConflict):
		writeError(w, r, http.StatusConflict, err.Error())
	case err != nil:
		s.storeError(w, r, err, "job")
	default:
		writeJSON(w, http.StatusAccepted, toJobJSON(job))
	}
}
