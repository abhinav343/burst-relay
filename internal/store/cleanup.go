package store

import (
	"context"
	"log/slog"
	"time"
)

// KeepDeliveries is how long the history of a finished delivery stays.
const KeepDeliveries = 30 * 24 * time.Hour

// CleanUp removes deliveries that ended before a time, with their tries, and
// returns how many. Alerts stay. So does the newest delivery of each event for
// each receiver: it is how queue knows that corrections must follow, and a
// retraction can come months later.
func (s *Store) CleanUp(ctx context.Context, before time.Time) (total int64, err error) {
	const step = 1000 // short transactions, so that nobody waits for this
	for {
		tag, err := s.pool.Exec(ctx, `DELETE FROM deliveries WHERE id IN (
			SELECT d.id FROM deliveries d WHERE d.state <> 'pending' AND d.finished_at < $1
			  AND (d.event_key = '' OR EXISTS (SELECT 1 FROM deliveries e
				WHERE e.subscription_id = d.subscription_id AND e.event_key = d.event_key AND e.id > d.id))
			ORDER BY d.id LIMIT $2 FOR UPDATE SKIP LOCKED)`, before, step)
		if err != nil {
			return total, err
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < step {
			return total, nil
		}
	}
}

// KeepClean cleans up now and then until the context ends. A failure is not worth
// stopping the relay for: the next round does what this one left.
func (s *Store) KeepClean(ctx context.Context, every time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		n, err := s.CleanUp(ctx, time.Now().Add(-KeepDeliveries))
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			log.Error("clean-up", "error", err)
		case n > 0:
			log.Info("removed old deliveries", "count", n)
		}
		// Every round and not only the first: the version before may still be
		// running beside this one, or have been back for a while. One at a time,
		// because a new alert waits until the disk has what was written before it.
		n, err = s.MoveTestMaps(ctx, 1, 200*time.Millisecond)
		if n > 0 {
			log.Info("moved sky maps of test alerts to their own table", "count", n)
		}
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			log.Error("moving sky maps", "error", err)
		}
		n, err = s.DropTestMaps(ctx, time.Now().Add(-KeepTestMaps))
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			log.Error("clean-up of sky maps", "error", err)
		case n > 0:
			log.Info("removed old sky maps of test alerts", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
