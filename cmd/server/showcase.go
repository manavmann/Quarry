package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"quarry/internal/store"
)

const fixtureClockOffset = 48*time.Hour + 12*time.Minute

type showcaseFixture struct {
	name, branch                string
	offset                      time.Duration
	unitSeconds, publishSeconds int
	failFirst                   bool
}

var showcaseFixtures = []showcaseFixture{
	{name: "Publish toolchain", branch: "main"},
	{name: "Verify main branch", branch: "main", offset: 28*time.Hour + 25*time.Minute},
	{name: "Release candidate", branch: "release/rc", offset: 48*time.Hour + 2*time.Minute, unitSeconds: 4, failFirst: true},
	{name: "Package Linux release", branch: "release/linux", offset: 48*time.Hour + 7*time.Minute, publishSeconds: 12},
	{name: "Audit dependencies", branch: "maintenance/dependency-audit", offset: 16 * time.Minute, unitSeconds: 2},
	{name: "Rebuild image index", branch: "ci/image-index", offset: 2*time.Hour + 35*time.Minute, publishSeconds: 7},
	{name: "Verify ARM64 packaging", branch: "feature/arm64-packaging", offset: 26*time.Hour + 20*time.Minute, unitSeconds: 5},
	{name: "Check migration compatibility", branch: "feature/sqlite-migrations", offset: 28*time.Hour + 34*time.Minute, unitSeconds: 9},
	{name: "Bundle release notes", branch: "docs/release-notes", offset: 47*time.Hour + 35*time.Minute, publishSeconds: 3},
	{name: "Publish SDK checksums", branch: "release/sdk", offset: 47*time.Hour + 49*time.Minute, unitSeconds: 3, publishSeconds: 5},
}

func findShowcaseFixture(slot string) (showcaseFixture, error) {
	n, err := strconv.Atoi(slot)
	if err != nil || n < 1 || n > len(showcaseFixtures) {
		return showcaseFixture{}, fmt.Errorf("unknown showcase fixture %q", slot)
	}
	return showcaseFixtures[n-1], nil
}

func writeShowcaseFixtures(w io.Writer, args []string) error {
	switch len(args) {
	case 0:
		for i, fixture := range showcaseFixtures {
			if _, err := fmt.Fprintln(w, i+1, fixture.branch); err != nil {
				return err
			}
		}
		return nil
	case 1:
		fixture, err := findShowcaseFixture(args[0])
		if err != nil {
			return err
		}
		return fixture.writePipeline(w)
	default:
		return errors.New("usage: server showcase-fixtures [slot]")
	}
}

func (f showcaseFixture) writePipeline(w io.Writer) error {
	unit := ":"
	if f.failFirst {
		unit = fmt.Sprintf(`if [ "$QUARRY_ATTEMPT" -eq 1 ]; then sleep %d; echo "Unit check failed on attempt one"; exit 7; fi`, f.unitSeconds)
	} else if f.unitSeconds > 0 {
		unit = fmt.Sprintf("sleep %d", f.unitSeconds)
	}
	publish := ":"
	if f.publishSeconds > 0 {
		publish = fmt.Sprintf("sleep %d", f.publishSeconds)
	}
	_, err := fmt.Fprintf(w, `name: %q
jobs:
  - name: build
    image: alpine:3.20
    steps:
      - echo "Assembling release bundle"
      - |
        mkdir -p dist; printf 'manifest: verified\n' > dist/manifest.txt
    artifacts: [dist/manifest.txt]
  - name: unit-tests
    image: alpine:3.20
    needs: [build]
    steps:
      - echo "Running unit checks"
      - %q
      - echo "Unit checks passed"
  - name: lint
    image: alpine:3.20
    needs: [build]
    steps:
      - echo "Checking source and configuration"
  - name: publish
    image: alpine:3.20
    needs: [unit-tests, lint]
    steps:
      - echo "Release checks passed"
      - %q
`, f.name, unit, publish)
	return err
}

func showcaseRun(args []string) (err error) {
	if len(args) < 2 || len(args) > 4 {
		return errors.New("usage: server showcase-run <slot> <run-id> [source-db] [previous-run-id]")
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.fixtureStart.IsZero() {
		return errors.New("showcase-run requires QUARRY_FIXTURE_START")
	}
	fixture, err := findShowcaseFixture(args[0])
	if err != nil {
		return err
	}
	id := args[1]
	var source string
	if len(args) >= 3 && args[2] != "" {
		source = args[2]
		if filepath.Clean(source) == filepath.Clean(cfg.dbPath) {
			return errors.New("showcase source and target must be different databases")
		}
		if _, err := os.Stat(source); errors.Is(err, os.ErrNotExist) {
			return store.ErrShowcaseRunUnavailable
		} else if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st, err := store.Open(ctx, cfg.dbPath)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, st.Close()) }()

	outcome := store.RunSucceeded
	var minimum int64
	if fixture.failFirst {
		outcome = store.RunFailed
		minimum = int64(fixture.unitSeconds) * time.Second.Milliseconds()
	}
	createdAt := cfg.fixtureStart.Add(fixture.offset).UnixMilli()
	if err := st.PlaceShowcaseRun(ctx, id, createdAt, outcome, source, minimum); err != nil {
		return err
	}
	if fixture.failFirst && len(args) == 4 && args[3] != "" {
		previous := args[3]
		if decoded, err := hex.DecodeString(previous); err != nil || len(decoded) != 8 || previous == id {
			return errors.New("invalid previous showcase run ID")
		}
		backup := cfg.dbPath + "." + previous + ".bak"
		return st.RetireShortShowcaseRun(ctx, previous, fixture.name, minimum, backup)
	}
	return nil
}
