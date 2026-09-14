package cli

import (
	"context"
	"os/exec"
	"strings"
)

type sourceRevision struct {
	ref, commit string
}

// workspaceRevision captures the checked-out base of a bundled workspace.
// A detached checkout still has a commit, and a non-Git workspace remains
// a valid pipeline source.
func workspaceRevision(ctx context.Context, dir string) sourceRevision {
	commit, err := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "--verify", "HEAD").Output()
	if err != nil {
		return sourceRevision{}
	}
	ref, _ := exec.CommandContext(ctx, "git", "-C", dir, "symbolic-ref", "--quiet", "HEAD").Output()
	return sourceRevision{ref: strings.TrimSpace(string(ref)), commit: strings.TrimSpace(string(commit))}
}
