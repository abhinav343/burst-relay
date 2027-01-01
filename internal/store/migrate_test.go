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

// The version before knows nothing of the newest tables and columns, and a
// release may have both running side by side.
func TestOldVersionRunsOnNewTables(t *testing.T) {
	ctx, s := context.Background(), open(t)
	if v := tableVersion(t, s); v != 4 {
		t.Fatalf("table version %d; does this test suit it?", v)
	}
	var seq int64
	if err := s.pool.QueryRow(ctx, `
		INSERT INTO notices (source, topic, partition, kafka_offset, sha256, raw, received_at, published_at,
			format, mission, instrument, kind, event_key, event_name, alert_type, is_test, not_a_burst, title,
			trigger_time, alert_time, ra, dec, error_deg, containment, far_hz, has_skymap, skymap_url, parse_error)
		VALUES ('sim', 't', 0, 7, '\x01', '\x02', now(), now(), 'json', 'Fermi', '', 'burst', 'k', 'k', 'initial', false, false, 'kept',
			now(), now(), 1, 2, 3, 0.9, 1, false, '', '')
		ON CONFLICT DO NOTHING RETURNING seq`).Scan(&seq); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Notice(ctx, seq); err != nil || n.Title != "kept" || n.Trace != "" {
		t.Fatalf("%+v, %v", n, err)
	}

	// It does not find a sky map that is in a table of its own, but it has to
	// say so and not hand out nothing as if it were the original.
	x := withMap(8, true)
	must[int](t)(s.Save(ctx, []Incoming{x}, t0))
	var b []byte
	var format string
	var gone bool
	if err := s.pool.QueryRow(ctx, `SELECT raw, format, raw = '' AND sha256 <> sha256(raw) FROM notices WHERE kafka_offset = 8`).Scan(&b, &format, &gone); err != nil || !gone {
		t.Errorf("the version before says gone = %v, %v", gone, err)
	}
	if got := must[[]Key](t)(s.Missing(ctx, x.Source, []Key{key(x)})); len(got) != 0 {
		t.Errorf("missing %v", got)
	}
}

// A change of the table has to wait for whoever uses it, and everybody else then
// waits behind the change. Better to give up.
func TestTableChangeDoesNotHoldEverybodyUp(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, undo, busy string }{
		{"00003 and the nightly backup", `DROP TABLE test_maps; ALTER TABLE notices DROP COLUMN traceparent; DELETE FROM goose_db_version WHERE version_id >= 3`,
			`SELECT count(*) FROM notices`},
		{"00004 and a long write", `DROP TABLE test_maps; DELETE FROM goose_db_version WHERE version_id >= 4`,
			`UPDATE notices SET title = '' WHERE false`},
	} {
		t.Run(c.name, func(t *testing.T) { // in turn: a relay that starts waits for others that start
			ctx, url := context.Background(), pgtest.URL(t)
			s, err := Open(ctx, url)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, err := s.pool.Exec(ctx, c.undo); err != nil {
				t.Fatal(err)
			}
			busy, err := s.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer busy.Rollback(ctx)
			if _, err := busy.Exec(ctx, c.busy); err != nil {
				t.Fatal(err)
			}
			began := time.Now()
			octx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			if x, err := Open(octx, url); err == nil {
				x.Close()
				t.Error("it changed a table that somebody was using")
			}
			if took := time.Since(began); took > 10*time.Second {
				t.Errorf("it stood in the way for %v", took)
			}
			busy.Rollback(ctx)
			x, err := Open(ctx, url)
			if err != nil {
				t.Fatal("and later:", err)
			}
			x.Close()
		})
	}
}
