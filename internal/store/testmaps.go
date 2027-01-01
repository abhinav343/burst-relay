package store

import (
	"context"
	"errors"
	"math"
	"time"
)

// KeepTestMaps is how long the original of a test alert with a sky map stays.
const KeepTestMaps = 7 * 24 * time.Hour

// largeMap is the size in bytes from which the map itself must be in an alert,
// and not just a link to it.
const largeMap = 100_000

// ErrNotKept is what Raw says when an original is no longer there.
var ErrNotKept = errors.New("this was a test alert with a large sky map, and its original is only kept for 7 days")

// isTestMap says which originals go into the table test_maps and not into
// notices. The gravitational-wave detectors send about fifty a day, a megabyte
// each. In a table of their own the nightly backup can leave them out.
func isTestMap(x *Incoming) bool {
	return x.Notice.Test && x.Notice.HasSkymap && len(x.Raw) > largeMap
}

// MoveTestMaps puts the originals that older versions stored in notices where
// they belong, newest first, and returns how many. It takes a few at a time and
// rests in between, so that new alerts do not wait for it. It can be stopped at
// any time and goes on from there the next time.
func (s *Store) MoveTestMaps(ctx context.Context, step int, pause time.Duration) (moved int64, err error) {
	below := int64(math.MaxInt64) // what is above has been looked at
	for {
		var n, lowest int64
		// One statement, so an original is always in exactly one of the two.
		err := s.pool.QueryRow(ctx, `
			WITH m AS MATERIALIZED (
				SELECT seq, raw FROM notices WHERE seq < $1 AND is_test AND has_skymap AND octet_length(raw) > $2
				ORDER BY seq DESC LIMIT $3 FOR UPDATE SKIP LOCKED),
			put AS (INSERT INTO test_maps SELECT seq, raw FROM m),
			emptied AS (UPDATE notices n SET raw = '' FROM m WHERE n.seq = m.seq)
			SELECT count(*), coalesce(min(seq), 0) FROM m`, below, largeMap, step).Scan(&n, &lowest)
		if err != nil {
			return moved, err
		}
		if n == 0 {
			return moved, nil
		}
		moved, below = moved+n, lowest
		select {
		case <-ctx.Done():
			return moved, ctx.Err()
		case <-time.After(pause):
		}
	}
}

// DropTestMaps removes the originals of test alerts that came before a time and
// have a large sky map in them. It returns how many. What was read from the
// alert stays, and so does its hash: Raw can tell by it that something was
// there, and Save that the alert is not new.
func (s *Store) DropTestMaps(ctx context.Context, before time.Time) (total int64, err error) {
	const step = 100 // short transactions here too
	for {
		tag, err := s.pool.Exec(ctx, `DELETE FROM test_maps WHERE seq IN (
			SELECT m.seq FROM test_maps m JOIN notices n ON n.seq = m.seq WHERE n.received_at < $1
			ORDER BY m.seq LIMIT $2 FOR UPDATE OF m SKIP LOCKED)`, before, step)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < step {
			return total, nil
		}
	}
}
