// Package store keeps alerts, subscriptions and deliveries in PostgreSQL.
package store

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abhinav343/burst-relay/internal/crash"
	"github.com/abhinav343/burst-relay/notice"
)

//go:embed schema.sql
var schema string

const (
	lockWriter  = 0x6275727374 // "burst"
	lockMigrate = lockWriter + 1
	// Channel is where PostgreSQL announces new alerts and deliveries.
	Channel = "burst_relay"
	// GiveUpAfter is how long the relay keeps trying to deliver an alert.
	GiveUpAfter = 24 * time.Hour
)

// ErrNotFound means there is no such row.
var ErrNotFound = errors.New("not found")

// Store is safe for use by many goroutines and by many relays at once.
type Store struct{ pool *pgxpool.Pool }

// Open connects and creates the tables if they are missing.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	s := &Store{pool}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(lockMigrate)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("set up the database: %w", err)
	}
	return s, nil
}

// Close closes every connection.
func (s *Store) Close() { s.pool.Close() }

// Ping checks that the database answers.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Incoming is an alert as it came off Kafka.
type Incoming struct {
	Source    string // which broker, so test and real alerts never mix
	Topic     string
	Partition int32
	Offset    int64
	Published time.Time
	Raw       []byte
	Notice    notice.Notice
}

// Save stores alerts and queues their deliveries, all or nothing. Alerts it
// already has are skipped. It returns how many were new.
func (s *Store) Save(ctx context.Context, in []Incoming, now time.Time) (int, error) {
	n, err := s.save(ctx, in, now)
	if !isDataError(err) {
		return n, err
	}
	// PostgreSQL refused a value. One strange alert must not hold up the
	// others, so go one at a time and keep the bad one as bytes only.
	total := 0
	for _, one := range in {
		n, err := s.save(ctx, []Incoming{one}, now)
		if isDataError(err) {
			one.Notice = notice.Notice{Format: "unknown", Kind: notice.KindOther, AlertType: notice.Initial,
				Title: "Alert that could not be stored as read", ParseError: "the database refused a field"}
			n, err = s.save(ctx, []Incoming{one}, now)
		}
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

// IsBadValue reports whether PostgreSQL refused a value, such as text with a
// zero byte in it.
func IsBadValue(err error) bool { return isDataError(err) }

func isDataError(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && strings.HasPrefix(pe.Code, "22")
}

func (s *Store) save(ctx context.Context, in []Incoming, now time.Time) (int, error) {
	fresh := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// One writer at a time. Without this, number 8 could become visible
		// before number 7, and a reader that had moved on to 8 would miss 7.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(lockWriter)); err != nil {
			return err
		}
		subs, err := subscriptions(ctx, tx, `WHERE active`)
		if err != nil {
			return err
		}
		for _, x := range in {
			seq, err := insertNotice(ctx, tx, x, now)
			if errors.Is(err, pgx.ErrNoRows) {
				continue // already here
			}
			if err != nil {
				return err
			}
			fresh++
			crash.Point("after-insert")
			for _, sub := range subs {
				if err := queue(ctx, tx, sub, seq, &x.Notice, now); err != nil {
					return err
				}
			}
		}
		if fresh > 0 {
			if _, err := tx.Exec(ctx, `SELECT pg_notify($1, 'new')`, Channel); err != nil {
				return err
			}
		}
		crash.Point("before-commit")
		return nil
	})
	if err != nil {
		return 0, err
	}
	crash.Point("after-commit")
	return fresh, nil
}

func insertNotice(ctx context.Context, tx pgx.Tx, x Incoming, now time.Time) (seq int64, err error) {
	sum := sha256.Sum256(x.Raw)
	n := &x.Notice
	var published *time.Time
	if !x.Published.IsZero() {
		published = &x.Published
	}
	raw := x.Raw
	if raw == nil {
		raw = []byte{}
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO notices (source, topic, partition, kafka_offset, sha256, raw, received_at, published_at,
			format, mission, instrument, kind, event_key, event_name, alert_type, is_test, not_a_burst, title,
			trigger_time, alert_time, ra, dec, error_deg, containment, far_hz, has_skymap, skymap_url, parse_error)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28)
		ON CONFLICT DO NOTHING RETURNING seq`,
		x.Source, x.Topic, x.Partition, x.Offset, sum[:], raw, now, published,
		n.Format, n.Mission, n.Instrument, n.Kind, n.EventKey, n.EventName, n.AlertType, n.Test, n.NotABurst, n.Title,
		n.TriggerTime, n.AlertTime, n.RA, n.Dec, n.ErrorDeg, n.Containment, n.FAR, n.HasSkymap, n.SkymapURL, n.ParseError,
	).Scan(&seq)
	return seq, err
}

// queue adds a delivery if the subscription wants the alert, or was already
// sent something about the same event.
func queue(ctx context.Context, tx pgx.Tx, sub Subscription, seq int64, n *notice.Notice, now time.Time) error {
	followed := false
	if ok, _ := sub.Filter.Match(n, now); !ok {
		if n.EventKey == "" {
			return nil
		}
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM deliveries WHERE subscription_id = $1 AND event_key = $2)`,
			sub.ID, n.EventKey).Scan(&followed)
		if err != nil || !followed {
			return err
		}
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO deliveries (subscription_id, notice_seq, event_key, followed, next_at, created_at, give_up_at)
		VALUES ($1, $2, $3, $4, $5, $5, $6)`, sub.ID, seq, n.EventKey, followed, now, now.Add(GiveUpAfter))
	return err
}

// Stored is an alert with what the relay added to it.
type Stored struct {
	Seq         int64      `json:"seq"`
	Source      string     `json:"source"`
	Partition   int32      `json:"partition"`
	Offset      int64      `json:"offset"`
	ReceivedAt  time.Time  `json:"received_at"`
	PublishedAt *time.Time `json:"published_at,omitempty"`
	Size        int        `json:"size"`
	notice.Notice
}

const noticeCols = `seq, source, topic, partition, kafka_offset, received_at, published_at, octet_length(raw),
	format, mission, instrument, kind, event_key, event_name, alert_type, is_test, not_a_burst, title,
	trigger_time, alert_time, ra, dec, error_deg, containment, far_hz, has_skymap, skymap_url, parse_error`

func scanNotice(row pgx.CollectableRow) (Stored, error) {
	var x Stored
	err := row.Scan(&x.Seq, &x.Source, &x.Topic, &x.Partition, &x.Offset, &x.ReceivedAt, &x.PublishedAt, &x.Size,
		&x.Format, &x.Mission, &x.Instrument, &x.Kind, &x.EventKey, &x.EventName, &x.AlertType, &x.Test, &x.NotABurst, &x.Title,
		&x.TriggerTime, &x.AlertTime, &x.RA, &x.Dec, &x.ErrorDeg, &x.Containment, &x.FAR, &x.HasSkymap, &x.SkymapURL, &x.ParseError)
	x.ReceivedAt = x.ReceivedAt.UTC()
	for _, t := range []**time.Time{&x.PublishedAt, &x.TriggerTime, &x.AlertTime} {
		if *t != nil {
			u := (*t).UTC()
			*t = &u
		}
	}
	return x, err
}

// Query picks alerts. Zero values mean "any".
type Query struct {
	After, Before int64
	EventKey      string
	Mission, Kind string
	Text          string // part of the title or event
	HideTests     bool
	Limit         int
	OldestFirst   bool
}

// Notices lists alerts, newest first unless asked otherwise.
func (s *Store) Notices(ctx context.Context, q Query) ([]Stored, error) {
	if q.Limit <= 0 || q.Limit > 500 {
		q.Limit = 100
	}
	order := "DESC"
	if q.OldestFirst {
		order = "ASC"
	}
	like := "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(q.Text) + "%"
	rows, err := s.pool.Query(ctx, `SELECT `+noticeCols+` FROM notices
		WHERE seq > $1 AND ($2 = 0 OR seq < $2) AND ($3 = '' OR event_key = $3)
		  AND ($4 = '' OR lower(mission) = lower($4)) AND ($5 = '' OR kind = $5)
		  AND ($6 = '%%' OR title ILIKE $6 OR event_key ILIKE $6 OR event_name ILIKE $6)
		  AND NOT ($7 AND is_test)
		ORDER BY seq `+order+` LIMIT $8`,
		q.After, q.Before, q.EventKey, q.Mission, q.Kind, like, q.HideTests, q.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanNotice)
}

// Notice gets one alert.
func (s *Store) Notice(ctx context.Context, seq int64) (Stored, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+noticeCols+` FROM notices WHERE seq = $1`, seq)
	if err != nil {
		return Stored{}, err
	}
	return one(pgx.CollectOneRow(rows, scanNotice))
}

// Raw gets the bytes exactly as NASA sent them.
func (s *Store) Raw(ctx context.Context, seq int64) ([]byte, string, error) {
	var b []byte
	var format string
	err := s.pool.QueryRow(ctx, `SELECT raw, format FROM notices WHERE seq = $1`, seq).Scan(&b, &format)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return b, format, err
}

// LastSeq is the newest alert number, or 0.
func (s *Store) LastSeq(ctx context.Context) (seq int64, err error) {
	err = s.pool.QueryRow(ctx, `SELECT coalesce(max(seq), 0) FROM notices`).Scan(&seq)
	return seq, err
}

func one[T any](v T, err error) (T, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return v, err
}

// Listen calls f each time something new is stored, by this relay or another
// on the same database. It returns when the context ends or the line breaks.
func (s *Store) Listen(ctx context.Context, f func()) error {
	c, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer c.Release()
	if _, err := c.Exec(ctx, `LISTEN `+Channel); err != nil {
		return err
	}
	defer func() { // do not hand a listening connection to someone else
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		if _, err := c.Exec(cctx, `UNLISTEN *`); err != nil {
			c.Conn().Close(cctx)
		}
	}()
	f() // whatever came in before we were listening
	for {
		if _, err := c.Conn().WaitForNotification(ctx); err != nil {
			return err
		}
		f()
	}
}
