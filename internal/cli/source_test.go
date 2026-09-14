package cli

import (
	"os"
	"os/exec"
	"testing"
)

func TestWorkspaceRevisionTracksBranchAndDetachedHead(t *testing.T) {
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", append([]string{"-C", dir, "-c", "commit.gpgsign=false"}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1", "GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.invalid", "GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.invalid")
		if result, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v, %s", args, err, result)
		}
	}
	run("init", "--initial-branch=release")
	run("commit", "--allow-empty", "-m", "fixture")
	branch := workspaceRevision(t.Context(), dir)
	if branch.ref != "refs/heads/release" || len(branch.commit) != 40 {
		t.Fatalf("branch revision = %+v", branch)
	}
	run("switch", "--detach", "HEAD")
	detached := workspaceRevision(t.Context(), dir)
	if detached.ref != "" || detached.commit != branch.commit {
		t.Fatalf("detached revision = %+v", detached)
	}
	if plain := workspaceRevision(t.Context(), t.TempDir()); plain != (sourceRevision{}) {
		t.Fatalf("plain workspace = %+v", plain)
	}
}
