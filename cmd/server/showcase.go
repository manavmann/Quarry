package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"quarry/internal/store"
)

const fixtureClockOffset = 48*time.Hour + 12*time.Minute

// showcase-run is a local maintenance command for the demo database.
// It has no HTTP endpoint and only operates with the showcase clock enabled.
func showcaseRun(args []string) (err error) {
	if len(args) < 3 || len(args) > 4 {
		return errors.New("usage: server showcase-run <run-id> <fixture-offset> <state> [source-db]")
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.fixtureStart.IsZero() {
		return errors.New("showcase-run requires QUARRY_FIXTURE_START")
	}
	offset, err := time.ParseDuration(args[1])
	if err != nil {
		return fmt.Errorf("fixture offset: %w", err)
	}
	var source string
	if len(args) == 4 {
		source = args[3]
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
	createdAt := cfg.fixtureStart.Add(offset).UnixMilli()
	return st.PlaceShowcaseRun(ctx, args[0], createdAt, args[2], source)
}
