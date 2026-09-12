package scheduler

import (
	"errors"
	"testing"
	"time"

	"quarry/internal/store"
)

func TestHeartbeatSilenceRevokesBeforeLeaseExpiry(t *testing.T) {
	s, st, clk := newScheduler(t, 30*time.Second)
	ctx := t.Context()
	clk.ms.Add(30000)
	runID, ids := dag(t, st, []string{"build"}, map[string]spec{"build": {maxAtt: 2}})
	first := claim(t, s, "first", nil)
	clk.ms.Add(15000)
	if got, err := s.Heartbeat(ctx, "first", []JobRef{{JobID: first.ID, Attempt: 1}}); err != nil || got[0].Directive != DirectiveContinue {
		t.Fatalf("renewal = %+v, %v", got, err)
	}
	renewed := getJob(t, st, first.ID)
	clk.ms.Store(renewed.LastHeartbeatAt + HeartbeatSilence.Milliseconds() - 1)
	if rep, err := s.TickSilence(ctx); err != nil || len(rep.Requeued) != 0 {
		t.Fatalf("at threshold = %+v, %v", rep, err)
	}
	clk.ms.Add(1)
	if rep, err := s.TickSilence(ctx); err != nil || len(rep.Requeued) != 1 || rep.Requeued[0] != ids["build"] {
		t.Fatalf("after threshold = %+v, %v", rep, err)
	}
	if st.Now() >= renewed.LeaseExpiresAt {
		t.Fatal("lease expired before the silence sweep")
	}
	tick(t, s)
	replacement := claim(t, s, "replacement", nil)
	if replacement == nil || replacement.Attempt != 2 {
		t.Fatalf("replacement = %+v", replacement)
	}
	if _, err := s.Complete(ctx, first.ID, 1, ok); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale completion = %v", err)
	}
	if count(eventTypes(t, st, runID), "job.requeued") != 1 {
		t.Fatal("sweeps recorded duplicate recovery")
	}
}

func TestHeartbeatSilenceRespectsStartupGraceAndCancel(t *testing.T) {
	s, st, clk := newScheduler(t, 30*time.Second)
	runID, ids := dag(t, st, []string{"build"}, map[string]spec{"build": {maxAtt: 2}})
	claim(t, s, "first", nil)
	clk.ms.Add(21000)
	if rep, err := s.TickSilence(t.Context()); err != nil || len(rep.Requeued)+len(rep.Failed) != 0 {
		t.Fatalf("startup grace = %+v, %v", rep, err)
	}
	if _, err := s.CancelRun(t.Context(), runID); err != nil {
		t.Fatal(err)
	}
	clk.ms.Add(9001)
	if rep, err := s.TickSilence(t.Context()); err != nil || len(rep.Failed) != 1 || len(rep.Requeued) != 0 {
		t.Fatalf("cancel during loss = %+v, %v", rep, err)
	}
	wantState(t, st, ids["build"], store.JobFailed)
}
