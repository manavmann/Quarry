package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// ErrShowcaseRunUnavailable means the candidate did not have the terminal
// outcome needed by a showcase slot.
var ErrShowcaseRunUnavailable = errors.New("showcase run is missing or has a different outcome")

// ShowcaseLastActivity lets a restarted demo server resume its display clock.
func (s *Store) ShowcaseLastActivity(ctx context.Context) (int64, error) {
	var last int64
	err := s.db.QueryRowContext(ctx, `SELECT MAX(
		COALESCE((SELECT MAX(created_at) FROM events), 0),
		COALESCE((SELECT MAX(last_seen_at) FROM runners), 0))`).Scan(&last)
	return last, err
}

const showcaseJobs = "SELECT id FROM jobs WHERE run_id = ?2"

type showcaseTable struct {
	name, where string
	times       []string
}

var showcaseTables = []showcaseTable{
	{"runs", "id = ?2", []string{"created_at", "started_at", "finished_at"}},
	{"jobs", "run_id = ?2", []string{"queued_at", "started_at", "finished_at", "lease_expires_at", "cancel_requested_at", "last_heartbeat_at"}},
	{"job_attempts", "job_id IN (" + showcaseJobs + ")", []string{"started_at", "finished_at"}},
	{"job_deps", "job_id IN (" + showcaseJobs + ")", nil},
	{"log_chunks", "job_id IN (" + showcaseJobs + ")", nil},
	{"artifacts", "job_id IN (" + showcaseJobs + ")", []string{"created_at"}},
	{"idempotency_records", "job_id IN (" + showcaseJobs + ")", []string{"created_at"}},
	{"events", "run_id = ?2", []string{"created_at"}},
}

func (s *Store) PlaceShowcaseRun(ctx context.Context, id string, createdAt int64, expected, source string, minimum int64) (err error) {
	if expected != RunSucceeded && expected != RunFailed {
		return fmt.Errorf("unsupported showcase outcome %q", expected)
	}
	if source != "" {
		uri := url.URL{Scheme: "file", Path: filepath.ToSlash(source), RawQuery: "mode=ro"}
		if _, err := s.db.ExecContext(ctx, "ATTACH DATABASE ? AS legacy", uri.String()); err != nil {
			return fmt.Errorf("attach legacy showcase database: %w", err)
		}
		defer func() {
			_, detachErr := s.db.ExecContext(context.WithoutCancel(ctx), "DETACH DATABASE legacy")
			err = errors.Join(err, detachErr)
		}()
	}
	return s.Tx(ctx, func(tx *sql.Tx) error {
		var original int64
		err := showcaseOutcome(ctx, tx, "", id, expected, minimum, &original)
		if errors.Is(err, ErrNotFound) && source != "" {
			if err := showcaseOutcome(ctx, tx, "legacy.", id, expected, minimum, &original); err != nil {
				return unavailableShowcaseRun(err)
			}
			if err := copyShowcaseRun(ctx, tx, id); err != nil {
				return err
			}
		} else if err != nil {
			return unavailableShowcaseRun(err)
		}
		delta := createdAt - original
		if delta == 0 {
			return nil
		}
		for _, table := range showcaseTables {
			if err := applyFixtureOffset(ctx, tx, table, id, delta); err != nil {
				return err
			}
		}
		return nil
	})
}

func showcaseOutcome(ctx context.Context, tx *sql.Tx, schema, id, expected string, minimum int64, created *int64) error {
	query := "SELECT created_at, state"
	hasFailure := "0"
	if expected == RunFailed {
		hasFailure = "EXISTS (SELECT 1 FROM " + schema + "jobs WHERE run_id = run.id " +
			"AND name = 'unit-tests' AND state = 'failed' AND attempt = 1 AND exit_code = 7 AND finished_at - started_at >= ?1)"
	}
	query += ", " + hasFailure + " FROM " + schema + "runs AS run WHERE id = ?2"
	var state string
	var failure bool
	err := tx.QueryRowContext(ctx, query, minimum, id).Scan(created, &state, &failure)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if state != expected || (expected == RunFailed && !failure) {
		return ErrShowcaseRunUnavailable
	}
	return nil
}

func (s *Store) RetireShortShowcaseRun(ctx context.Context, id, name string, minimum int64, backup string) error {
	const shortFailure = `SELECT EXISTS (
		SELECT 1 FROM runs AS r JOIN jobs AS j ON j.run_id = r.id
		WHERE r.id = ? AND r.state = 'failed'
		  AND substr(r.pipeline_yaml, 1, instr(r.pipeline_yaml, char(10)) - 1)
		      IN ('name: ' || ?2, 'name: ' || json_quote(?2))
		  AND j.name = 'unit-tests' AND j.state = 'failed' AND j.attempt = 1
		  AND j.exit_code = 7 AND j.finished_at - j.started_at < ?3)`
	var eligible bool
	if err := s.db.QueryRowContext(ctx, shortFailure, id, name, minimum).Scan(&eligible); err != nil || !eligible {
		return err
	}
	if err := s.backupShowcase(ctx, backup); err != nil {
		return err
	}
	return s.Tx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, shortFailure, id, name, minimum).Scan(&eligible); err != nil || !eligible {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM idempotency_records WHERE job_id IN (SELECT id FROM jobs WHERE run_id = ?)", id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM events WHERE run_id = ?", id); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "DELETE FROM runs WHERE id = ?", id)
		return err
	})
}

func (s *Store) backupShowcase(ctx context.Context, backup string) error {
	if _, err := os.Stat(backup); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(backup), ".showcase-*.db")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err := file.Close(); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, "VACUUM INTO ?", file.Name()); err != nil {
		return fmt.Errorf("backup showcase database: %w", err)
	}
	return os.Rename(file.Name(), backup)
}

func unavailableShowcaseRun(err error) error {
	if errors.Is(err, ErrNotFound) {
		return ErrShowcaseRunUnavailable
	}
	return err
}

func copyShowcaseRun(ctx context.Context, tx *sql.Tx, id string) error {
	for _, table := range showcaseTables {
		// Insert the same payload and keep its order. Event IDs belong to
		// the receiving database, so a copy receives new event IDs.
		into, columns, order := table.name, "*", ""
		switch table.name {
		case "jobs":
			order = " ORDER BY position"
		case "events":
			columns = "run_id, job_id, type, detail_json, created_at"
			into += " (" + columns + ")"
			order = " ORDER BY id"
		}
		query := "INSERT INTO " + into + " SELECT " + columns + " FROM legacy." + table.name + " WHERE " + table.where + order
		if _, err := tx.ExecContext(ctx, query, nil, id); err != nil {
			return fmt.Errorf("copy showcase %s: %w", table.name, err)
		}
	}
	return nil
}

func applyFixtureOffset(ctx context.Context, tx *sql.Tx, table showcaseTable, id string, delta int64) error {
	if len(table.times) == 0 {
		return nil
	}
	var sets []string
	for _, col := range table.times {
		sets = append(sets, col+" = "+col+" + ?1")
	}
	switch table.name {
	case "events":
		sets = append(sets, fixtureJSONTimes("detail_json", "started_at", "lease_expires_at", "last_heartbeat_at"))
	case "idempotency_records":
		sets = append(sets, fixtureJSONTimes("response_body", "queued_at", "started_at", "finished_at", "lease_expires_at", "last_heartbeat_at"))
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+table.name+" SET "+strings.Join(sets, ", ")+" WHERE "+table.where, delta, id); err != nil {
		return fmt.Errorf("date showcase %s: %w", table.name, err)
	}
	return nil
}

func fixtureJSONTimes(column string, fields ...string) string {
	text := "CAST(" + column + " AS TEXT)"
	args := []string{text}
	for _, field := range fields {
		path := "'$." + field + "'"
		args = append(args, path, "json_extract("+text+", "+path+") + ?1")
	}
	return column + " = json_replace(" + strings.Join(args, ", ") + ")"
}
