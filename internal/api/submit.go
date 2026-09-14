package api

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"quarry/internal/pipeline"
	"quarry/internal/store"
)

// Trigger values recorded on runs.trigger.
const TriggerAPI = "api"

type submissionSource struct {
	ref, commit string
}

func parseSubmissionSource(ref, commit string) (submissionSource, error) {
	if len(ref) > 255 || strings.IndexFunc(ref, unicode.IsControl) >= 0 {
		return submissionSource{}, fmt.Errorf("ref must be at most 255 bytes without control characters")
	}
	if commit != "" {
		if len(commit) != 40 && len(commit) != 64 {
			return submissionSource{}, fmt.Errorf("commit_sha must be a full Git object ID")
		}
		if _, err := hex.DecodeString(commit); err != nil {
			return submissionSource{}, fmt.Errorf("commit_sha must be hexadecimal")
		}
	}
	return submissionSource{ref: ref, commit: strings.ToLower(commit)}, nil
}

// submitRun turns a validated pipeline into store rows and commits them in
// one transaction: the run (pending), one job per pipeline job, the
// dependency edges, and a run.created event. Root jobs are inserted as
// queued so a runner can claim them immediately; every other job waits as
// pending until the scheduler advances the DAG. maxAttempts is the
// scheduler-wide retry cap stamped on every job.
//
// This is deliberately not an HTTP handler: it is the only piece of
// submission logic in the package and the scheduler may later own it.
func submitRun(ctx context.Context, st *store.Store, runID string, p *pipeline.Pipeline, src string, maxAttempts int, source submissionSource) (*store.Run, []store.Job, error) {
	run := &store.Run{
		ID:           runID,
		PipelineYAML: src,
		Ref:          source.ref,
		CommitSHA:    source.commit,
		Trigger:      TriggerAPI,
		State:        store.RunPending,
	}
	roots := make(map[string]bool, len(p.Jobs))
	for _, name := range p.Roots() {
		roots[name] = true
	}
	ids := make(map[string]string, len(p.Jobs))
	jobs := make([]store.Job, 0, len(p.Jobs))
	var deps []store.JobDep
	for i := range p.Jobs {
		pj := &p.Jobs[i]
		spec, err := json.Marshal(pj)
		if err != nil {
			return nil, nil, fmt.Errorf("api: encode job %q: %w", pj.Name, err)
		}
		id := newID(8)
		ids[pj.Name] = id
		state := store.JobPending
		if roots[pj.Name] {
			state = store.JobQueued
		}
		jobs = append(jobs, store.Job{ID: id, Name: pj.Name, SpecJSON: spec, State: state, MaxAttempts: maxAttempts})
	}
	for i := range p.Jobs {
		pj := &p.Jobs[i]
		for _, need := range pj.Needs {
			deps = append(deps, store.JobDep{JobID: ids[pj.Name], NeedsJobID: ids[need]})
		}
	}

	err := st.Tx(ctx, func(tx *sql.Tx) error {
		if err := st.CreateRun(ctx, tx, run, jobs, deps); err != nil {
			return err
		}
		detail, _ := json.Marshal(map[string]any{"jobs": len(jobs), "roots": p.Roots()})
		return st.AppendEvent(ctx, tx, &store.Event{RunID: run.ID, Type: "run.created", DetailJSON: detail})
	})
	if err != nil {
		return nil, nil, err
	}
	return run, jobs, nil
}
