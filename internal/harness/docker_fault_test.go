//go:build docker

package harness

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"quarry/internal/executor"
	"quarry/internal/executor/docker"
	"quarry/internal/store"
)

const dockerFaultPipeline = `name: worker-loss
jobs:
  - name: build
    image: alpine:3.20
    steps:
      - 'echo "Docker fault attempt $QUARRY_ATTEMPT"; sleep 180'
  - name: deploy
    image: alpine:3.20
    needs: [build]
    steps: [true]
`

func dockerFaultHarness(t *testing.T, workers, maxAttempts int) *Harness {
	t.Helper()
	prefix := fmt.Sprintf("fault-%d-", time.Now().UnixNano())
	return New(t, Opts{
		Agents: workers, Capacity: 1, MaxAttempts: maxAttempts,
		Executor: func(name string) executor.Executor {
			e, err := docker.New(docker.Config{RunnerName: prefix + name})
			if err != nil {
				t.Fatal(err)
			}
			return e
		},
	})
}

func dockerAttempt(t *testing.T, h *Harness, run string, number int) *Job {
	t.Helper()
	var job *Job
	WaitFor(t, func() bool {
		d, err := h.Client().GetRun(run)
		if err != nil {
			return false
		}
		job = d.Job("build")
		return job != nil && job.State == store.JobRunning && job.Attempt == number &&
			strings.Contains(h.LogText(job.ID), fmt.Sprintf("\nDocker fault attempt %d\n", number))
	}, fmt.Sprintf("Docker output from attempt %d", number))
	return job
}

func dockerOwner(t *testing.T, h *Harness, job *Job) int {
	t.Helper()
	for i := range h.ags {
		if h.AgentID(i) == job.RunnerID {
			return i
		}
	}
	t.Fatalf("no worker owns job %s", job.ID)
	return -1
}

func TestDockerFaultHeartbeatAndStaleWrites(t *testing.T) {
	h := dockerFaultHarness(t, 2, 3)
	h.Clock().Advance(31 * time.Second)
	run := h.Submit(dockerFaultPipeline)
	first := dockerAttempt(t, h, run.Run.ID, 1)
	lost := dockerOwner(t, h, first)
	h.MuteHeartbeats(lost, true)
	h.Clock().Advance(10 * time.Second)
	if j := h.WaitJob(run.Run.ID, "build", store.JobRunning); j.Attempt != 1 {
		t.Fatalf("short heartbeat interruption reassigned job: %+v", j)
	}
	h.MuteHeartbeats(lost, false)
	now := h.Clock().Now()
	WaitFor(t, func() bool {
		j, err := h.Store().GetJob(t.Context(), h.Store().Reader(), first.ID)
		return err == nil && j.LastHeartbeatAt >= now
	}, "the original worker to renew")
	h.MuteHeartbeats(lost, true)
	h.Clock().Advance(21 * time.Second)
	replacement := dockerAttempt(t, h, run.Run.ID, 2)
	if replacement.RunnerID == first.RunnerID {
		t.Fatal("job returned to the worker missing heartbeats")
	}
	root := "/api/runner/jobs/" + first.ID
	for _, request := range []struct{ path, body string }{
		{"/complete", fmt.Sprintf(`{"runner_id":%q,"attempt":1,"status":"succeeded"}`, first.RunnerID)},
		{"/logs", fmt.Sprintf(`{"runner_id":%q,"attempt":1,"chunks":[{"seq":2,"data":"c3RhbGU="}]}`, first.RunnerID)},
		{"/attempts/1/artifacts/stale.txt", "stale"},
	} {
		if err := h.Client().do("POST", root+request.path, request.body, nil); err == nil || !strings.Contains(err.Error(), ": 409:") {
			t.Errorf("stale write %s = %v", request.path, err)
		}
	}
	if !attemptContainerRunning(t, first.ID, 1) {
		t.Fatal("partitioned Docker attempt stopped before receiving the fence")
	}
	h.MuteHeartbeats(lost, false)
	WaitFor(t, func() bool { return !attemptContainerRunning(t, first.ID, 1) }, "the stale Docker container to stop after reconnection")
	if _, err := h.Client().Cancel(run.Run.ID); err != nil {
		t.Fatal(err)
	}
	if done := h.WaitRun(run.Run.ID); done.Run.State != store.RunCancelled {
		t.Fatalf("cancelled replacement run = %+v", done)
	}
	for _, event := range h.Events(run.Run.ID) {
		if event.Type == "job.requeued" {
			var detail struct{ Reason string }
			if err := json.Unmarshal(event.Detail, &detail); err != nil || detail.Reason != "heartbeat_silence" {
				t.Fatalf("recovery event = %s, %v", event.Detail, err)
			}
			return
		}
	}
	t.Fatal("missing heartbeat recovery event")
}

func TestDockerFaultNetworkLossExhaustsAttemptBudget(t *testing.T) {
	h := dockerFaultHarness(t, 3, 2)
	h.Clock().Advance(31 * time.Second)
	run := h.Submit(dockerFaultPipeline)
	first := dockerAttempt(t, h, run.Run.ID, 1)
	firstOwner := dockerOwner(t, h, first)
	partition(h, firstOwner, true)
	h.Clock().Advance(21 * time.Second)
	second := dockerAttempt(t, h, run.Run.ID, 2)
	secondOwner := dockerOwner(t, h, second)
	if secondOwner == firstOwner {
		t.Fatal("network-partitioned worker claimed replacement attempt")
	}
	partition(h, secondOwner, true)
	h.Clock().Advance(21 * time.Second)
	done := h.WaitRun(run.Run.ID)
	job := done.Job("build")
	if job.Attempt != 2 || job.FailureKind != store.FailureLostRunner || done.Job("deploy").State != store.JobSkipped {
		t.Fatalf("exhausted pipeline = %+v, build = %+v", done.Run, job)
	}
	partition(h, firstOwner, false)
	partition(h, secondOwner, false)
}

func TestDockerFaultRestartKeepsTheOriginalRunningContainer(t *testing.T) {
	h := dockerFaultHarness(t, 2, 3)
	run := h.Submit(dockerFaultPipeline)
	first := dockerAttempt(t, h, run.Run.ID, 1)
	h.StopServer()
	h.Clock().Advance(31 * time.Second)
	h.StartServer()
	now := h.Clock().Now()
	WaitFor(t, func() bool {
		j, err := h.Store().GetJob(t.Context(), h.Store().Reader(), first.ID)
		return err == nil && j.LastHeartbeatAt >= now
	}, "the Docker attempt to renew after server restart")
	if current := h.WaitJob(run.Run.ID, "build", store.JobRunning); current.Attempt != 1 || current.RunnerID != first.RunnerID {
		t.Fatalf("restart reassigned Docker job: %+v", current)
	}
	if _, err := h.Client().Cancel(run.Run.ID); err != nil {
		t.Fatal(err)
	}
	if done := h.WaitRun(run.Run.ID); done.Run.State != store.RunCancelled {
		t.Fatalf("cancel after restart: %+v", done)
	}
}

func attemptContainerRunning(t *testing.T, id string, attempt int) bool {
	t.Helper()
	result, err := exec.CommandContext(t.Context(), "docker", "ps", "-q",
		"--filter", "label=quarry.job="+id, "--filter", fmt.Sprintf("label=quarry.attempt=%d", attempt)).Output()
	if err != nil {
		t.Fatal(err)
	}
	return len(strings.TrimSpace(string(result))) > 0
}

func partition(h *Harness, worker int, dead bool) {
	transport := h.ags[worker].net
	transport.heartbeat.Lock()
	defer transport.heartbeat.Unlock()
	transport.dead.Store(dead)
}

func TestDockerFaultCancellationDuringWorkerLoss(t *testing.T) {
	h := dockerFaultHarness(t, 2, 3)
	h.Clock().Advance(31 * time.Second)
	run := h.Submit(dockerFaultPipeline)
	first := dockerAttempt(t, h, run.Run.ID, 1)
	worker := dockerOwner(t, h, first)
	partition(h, worker, true)
	if _, err := h.Client().Cancel(run.Run.ID); err != nil {
		t.Fatal(err)
	}
	h.Clock().Advance(21 * time.Second)
	done := h.WaitRun(run.Run.ID)
	if j := done.Job("build"); j.Attempt != 1 || j.FailureKind != store.FailureLostRunner {
		t.Fatalf("cancelled lost job was retried or misclassified: %+v", j)
	}
	if d := done.Job("deploy"); d.State != store.JobCancelled {
		t.Fatalf("unstarted dependent = %+v", d)
	}
	partition(h, worker, false)
	WaitFor(t, func() bool { return !attemptContainerRunning(t, first.ID, 1) }, "cancelled orphan to stop on reconnection")
}
