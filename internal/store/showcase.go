package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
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

// PlaceShowcaseRun moves all timestamps in a terminal run by one offset.
// A legacy run can first be copied from a read-only database in the same
// artifact volume. The maintenance process owns this Store and connection.
func (s *Store) PlaceShowcaseRun(ctx context.Context, id string, createdAt int64, expected, source string) (err error) {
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
		err := showcaseOutcome(ctx, tx, "", id, expected, &original)
		if errors.Is(err, ErrNotFound) && source != "" {
			if err := showcaseOutcome(ctx, tx, "legacy.", id, expected, &original); err != nil {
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
			if err := shiftShowcaseTable(ctx, tx, table, id, delta); err != nil {
				return err
			}
		}
		return nil
	})
}

func showcaseOutcome(ctx context.Context, tx *sql.Tx, schema, id, expected string, created *int64) error {
	query := "SELECT created_at, state"
	hasFailure := "0"
	if expected == RunFailed {
		hasFailure = "EXISTS (SELECT 1 FROM " + schema + "jobs WHERE run_id = run.id " +
			"AND name = 'unit-tests' AND state = 'failed' AND attempt = 1 AND exit_code = 7)"
	}
	query += ", " + hasFailure + " FROM " + schema + "runs AS run WHERE id = ?"
	var state string
	var failure bool
	err := tx.QueryRowContext(ctx, query, id).Scan(created, &state, &failure)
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

func shiftShowcaseTable(ctx context.Context, tx *sql.Tx, table showcaseTable, id string, delta int64) error {
	if len(table.times) == 0 {
		return nil
	}
	var sets []string
	for _, col := range table.times {
		sets = append(sets, col+" = "+col+" + ?1")
	}
	switch table.name {
	case "events":
		sets = append(sets, shiftShowcaseJSON("detail_json", "started_at", "lease_expires_at", "last_heartbeat_at"))
	case "idempotency_records":
		sets = append(sets, shiftShowcaseJSON("response_body", "queued_at", "started_at", "finished_at", "lease_expires_at", "last_heartbeat_at"))
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+table.name+" SET "+strings.Join(sets, ", ")+" WHERE "+table.where, delta, id); err != nil {
		return fmt.Errorf("date showcase %s: %w", table.name, err)
	}
	return nil
}

func shiftShowcaseJSON(column string, fields ...string) string {
	text := "CAST(" + column + " AS TEXT)"
	args := []string{text}
	for _, field := range fields {
		path := "'$." + field + "'"
		args = append(args, path, "json_extract("+text+", "+path+") + ?1")
	}
	return column + " = json_replace(" + strings.Join(args, ", ") + ")"
}
