package store

import (
	"context"
	_ "embed"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/abhinav343/burst-relay/internal/pgtest"
)

// How the tables were made before they had version numbers.
//
//go:embed testdata/before_migrations.sql
var beforeMigrations string

func tableVersion(t *testing.T, s *Store) (v int64) {
	t.Helper()
	if err := s.pool.QueryRow(context.Background(), `SELECT max(version_id) FROM goose_db_version`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestOldDatabaseIsTakenOver(t *testing.T) {
	ctx, url := context.Background(), pgtest.URL(t)
	c, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, beforeMigrations); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, `INSERT INTO notices (source, topic, partition, kafka_offset, sha256, raw, received_at, format, mission, instrument, kind,
		event_key, event_name, alert_type, is_test, not_a_burst, title, has_skymap, skymap_url, parse_error)
		VALUES ('sim', 't', 0, 7, '\x01', '\x02', now(), 'json', 'Fermi', '', 'burst', 'k', 'k', 'initial', false, false, 'kept', false, '', '')`); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second start must change nothing
		s, err := Open(ctx, url)
		if err != nil {
			t.Fatal(err)
		}
		n, err := s.Notice(ctx, 1)
		if err != nil || n.Title != "kept" {
			t.Fatalf("the stored alert is %q, %v", n.Title, err)
		}
		if v := tableVersion(t, s); v < 1 {
			t.Fatalf("table version %d", v)
		}
		s.Close()
	}
}

func TestManyRelaysStartTogether(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url := pgtest.URL(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			s, err := Open(ctx, url)
			if err != nil {
				t.Error(err)
				return
			}
			s.Close()
		})
	}
	wg.Wait()
}

// Going back to the version before must work, or a bad release cannot be undone.
func TestOlderVersionStillStarts(t *testing.T) {
	ctx, url := context.Background(), pgtest.URL(t)
	s, err := Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO goose_db_version (version_id, is_applied) VALUES (9999, true)`); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if s, err = Open(ctx, url); err != nil {
		t.Fatal("a newer table version stopped the relay:", err)
	}
	s.Close()
}
