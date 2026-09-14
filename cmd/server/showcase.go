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

// showcase-run is a local maintenance command for the demo database.
// It has no HTTP endpoint and only operates with the showcase clock enabled.
func showcaseRun(args []string) (err error) {
	if len(args) < 3 || len(args) > 4 {
		return errors.New("usage: server showcase-run <run-id> <created-at> <state> [source-db]")
	}
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	if cfg.showcase.IsZero() {
		return errors.New("showcase-run requires QUARRY_SHOWCASE_CLOCK")
	}
	at, err := time.Parse(time.RFC3339, args[1])
	if err != nil {
		return fmt.Errorf("showcase created_at: %w", err)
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
	return st.PlaceShowcaseRun(ctx, args[0], at.UnixMilli(), args[2], source)
}
