package store

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/abhinav343/burst-relay/internal/crash"
	"github.com/abhinav343/burst-relay/internal/filter"
)

// Subscription is one receiver and what it wants.
type Subscription struct {
	ID           string        `json:"id"`
	Owner        string        `json:"owner,omitempty"` // only the operator gets to see it
	Name         string        `json:"name"`
	URL          string        `json:"url"`
	Secret       string        `json:"-"`
	Filter       filter.Filter `json:"filter"`
	Active       bool          `json:"active"`
	PausedReason string        `json:"paused_reason,omitempty"`
	FailingSince *time.Time    `json:"failing_since,omitempty"`
	CreatedAt    time.Time     `json:"created_at"`
	ConfirmedAt  *time.Time    `json:"confirmed_at,omitempty"` // when the receiver answered the check
	Waiting      int           `json:"waiting"`
	Sent         int           `json:"sent"`
	Dead         int           `json:"dead"`
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func subscriptions(ctx context.Context, q querier, where string, args ...any) ([]Subscription, error) {
	rows, err := q.Query(ctx, `SELECT id, owner, name, url, secret, filter, active, paused_reason, failing_since, created_at, confirmed_at
		FROM subscriptions `+where+` ORDER BY created_at, id`, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (x Subscription, err error) {
		err = r.Scan(&x.ID, &x.Owner, &x.Name, &x.URL, &x.Secret, &x.Filter, &x.Active, &x.PausedReason, &x.FailingSince, &x.CreatedAt, &x.ConfirmedAt)
		return x, err
	})
}

// Active lists the subscriptions that are being sent to.
func (s *Store) Active(ctx context.Context) ([]Subscription, error) {
	return subscriptions(ctx, s.pool, `WHERE active`)
}

// Subscriptions lists the ones this person may see, with counts.
func (s *Store) Subscriptions(ctx context.Context, who Who) ([]Subscription, error) {
	return s.counted(ctx, who, `WHERE `+mine, who.args()...)
}

// Subscription gets one, with counts.
func (s *Store) Subscription(ctx context.Context, who Who, id string) (Subscription, error) {
	l, err := s.counted(ctx, who, `WHERE `+mine+` AND id = $3`, who.args(id)...)
	if err != nil {
		return Subscription{}, err
	}
	if len(l) == 0 {
		return Subscription{}, ErrNotFound
	}
	return l[0], nil
}

func (s *Store) counted(ctx context.Context, who Who, where string, args ...any) ([]Subscription, error) {
	subs, err := subscriptions(ctx, s.pool, where, args...)
	if err != nil {
		return nil, err
	}
	for i := range subs {
		if !who.Operator {
			subs[i].Owner = ""
		}
		err := s.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state = 'pending'), count(*) FILTER (WHERE state = 'done'),
			count(*) FILTER (WHERE state = 'dead') FROM deliveries WHERE subscription_id = $1`, subs[i].ID).
			Scan(&subs[i].Waiting, &subs[i].Sent, &subs[i].Dead)
		if err != nil {
			return nil, err
		}
	}
	return subs, nil
}

func newSecret() string {
	b := make([]byte, 24)
	rand.Read(b)
	return "whsec_" + base64.StdEncoding.EncodeToString(b)
}

// AddSubscription stores a new subscription and gives it an id and a secret.
func (s *Store) AddSubscription(ctx context.Context, who Who, name, url string, f filter.Filter, now time.Time) (Subscription, error) {
	b := make([]byte, 8)
	rand.Read(b)
	x := Subscription{ID: "sub_" + hex.EncodeToString(b), Name: name, URL: url, Secret: newSecret(), Filter: f, CreatedAt: now.UTC()}
	if who.Operator {
		x.Active, x.ConfirmedAt = true, &x.CreatedAt // they answer for it themselves
	} else {
		x.PausedReason = Unchecked
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := mayAdd(ctx, tx, who); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO subscriptions (id, name, url, secret, filter, created_at, owner, active, paused_reason, confirmed_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, x.ID, x.Name, x.URL, x.Secret, x.Filter, x.CreatedAt, who.Owner, x.Active, x.PausedReason, x.ConfirmedAt)
		return err
	})
	if err != nil {
		return Subscription{}, err
	}
	return x, nil
}

// Change says what to alter in a subscription. Nil leaves a field alone.
type Change struct {
	Name   *string
	URL    *string
	Filter *filter.Filter
	Active *bool
}

// ChangeSubscription alters a subscription. Alerts that arrive while it is
// paused are not queued; ones that were already waiting go out when it resumes.
// With a new address, an account's receiver has to answer the check again.
func (s *Store) ChangeSubscription(ctx context.Context, who Who, id string, c Change) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var owner, url string
		var confirmed bool
		err := tx.QueryRow(ctx, `SELECT owner, url, confirmed_at IS NOT NULL FROM subscriptions WHERE `+mine+` AND id = $3 FOR UPDATE`,
			who.args(id)...).Scan(&owner, &url, &confirmed)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if owner != "" && c.URL != nil && *c.URL != url {
			confirmed = false
		}
		if !confirmed {
			if c.Active != nil && *c.Active {
				return ErrUnconfirmed
			}
			c.Active = nil // it is paused already, and for a better reason
		}
		_, err = tx.Exec(ctx, `UPDATE subscriptions SET
			name = coalesce($2, name), url = coalesce($3, url), filter = coalesce($4, filter),
			active = $6 AND coalesce($5, active),
			paused_reason = CASE WHEN NOT $6 THEN $7 WHEN $5 IS NULL THEN paused_reason WHEN $5 THEN '' ELSE 'paused by hand' END,
			confirmed_at = CASE WHEN $6 THEN confirmed_at END
			WHERE id = $1`, id, c.Name, c.URL, c.Filter, c.Active, confirmed, Unchecked)
		return err
	})
}

// NewSecret replaces the signing secret.
func (s *Store) NewSecret(ctx context.Context, who Who, id string) (string, error) {
	secret := newSecret()
	if err := found(s.pool.Exec(ctx, `UPDATE subscriptions SET secret = $4 WHERE `+mine+` AND id = $3`, who.args(id, secret)...)); err != nil {
		return "", err
	}
	return secret, nil
}

// Pause stops a subscription because of something the receiver said.
func (s *Store) Pause(ctx context.Context, id, reason string) error {
	return found(s.pool.Exec(ctx, `UPDATE subscriptions SET active = false, paused_reason = $2 WHERE id = $1`, id, reason))
}

// DeleteSubscription removes a subscription and its deliveries. Alerts stay.
func (s *Store) DeleteSubscription(ctx context.Context, who Who, id string) error {
	return found(s.pool.Exec(ctx, `DELETE FROM subscriptions WHERE `+mine+` AND id = $3`, who.args(id)...))
}

type tag interface{ RowsAffected() int64 }

func found[T tag](t T, err error) error {
	if err == nil && t.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// Job is a delivery that has been handed to a sender.
type Job struct {
	ID       int64
	Attempt  int
	Followed bool
	GiveUpAt time.Time
	Notice   Stored
}

// Claim hands out up to max deliveries that are due, and keeps them from other
// senders for the length of the lease. If the sender dies, the lease runs out
// and someone else gets them. A delivery waits while an earlier one about the
// same event is still pending.
func (s *Store) Claim(ctx context.Context, who, subID string, max int, now time.Time, lease time.Duration) ([]Job, error) {
	rows, err := s.pool.Query(ctx, `
		WITH due AS (
			SELECT d.id FROM deliveries d
			WHERE d.subscription_id = $1 AND d.state = 'pending' AND d.next_at <= $2 AND d.leased_until <= $2
			  AND EXISTS (SELECT 1 FROM subscriptions WHERE id = $1 AND active)
			  AND NOT EXISTS (SELECT 1 FROM deliveries e WHERE e.subscription_id = $1 AND e.event_key = d.event_key
				AND e.event_key <> '' AND e.state = 'pending' AND e.id < d.id)
			ORDER BY d.id LIMIT $3 FOR UPDATE SKIP LOCKED
		), taken AS (
			UPDATE deliveries SET attempts = attempts + 1, leased_until = $4, leased_by = $5 WHERE id IN (SELECT id FROM due)
			RETURNING id, attempts, followed, give_up_at, notice_seq
		)
		SELECT id, attempts, followed, give_up_at, notice_seq FROM taken ORDER BY id`,
		subID, now, max, now.Add(lease), who)
	if err != nil {
		return nil, err
	}
	jobs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (j Job, err error) {
		err = r.Scan(&j.ID, &j.Attempt, &j.Followed, &j.GiveUpAt, &j.Notice.Seq)
		return j, err
	})
	if err != nil {
		return nil, err
	}
	for i := range jobs {
		if jobs[i].Notice, err = s.Notice(ctx, jobs[i].Notice.Seq); err != nil {
			return nil, err
		}
	}
	if len(jobs) > 0 {
		crash.Point("after-claim")
	}
	return jobs, nil
}

// TakeBack ends the leases a relay of this name still held when it died, so
// that what it was sending goes out again at once. Only call it when no other
// relay with the same name can be running.
func (s *Store) TakeBack(ctx context.Context, who string) (int64, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE deliveries SET leased_until = '-infinity'
		WHERE state = 'pending' AND leased_by = $1 AND leased_until > '-infinity'`, who)
	return tag.RowsAffected(), err
}

// NextDue says when the next delivery for a subscription may be tried.
func (s *Store) NextDue(ctx context.Context, subID string) (t time.Time, ok bool, err error) {
	var p *time.Time
	err = s.pool.QueryRow(ctx, `SELECT min(greatest(next_at, leased_until)) FROM deliveries WHERE subscription_id = $1 AND state = 'pending'`, subID).Scan(&p)
	if err != nil || p == nil {
		return t, false, err
	}
	return *p, true, nil
}

// Result is what came of one try.
type Result struct {
	State  string // done, dead or pending
	NextAt time.Time
	Status int
	Error  string
	Took   time.Duration
}

// Finish records a try. If the lease ran out and another sender has taken the
// delivery since, only the try is written down.
func (s *Store) Finish(ctx context.Context, subID string, j Job, r Result, now time.Time) error {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO attempts (delivery_id, n, at, took_ms, status, error)
			SELECT $1, $2, $3, $4, $5, $6 WHERE EXISTS (SELECT 1 FROM deliveries WHERE id = $1) ON CONFLICT DO NOTHING`,
			j.ID, j.Attempt, now, r.Took.Milliseconds(), r.Status, r.Error); err != nil {
			return err
		}
		var finished *time.Time
		next := r.NextAt
		if r.State != "pending" {
			finished, next = &now, now
		}
		if _, err := tx.Exec(ctx, `UPDATE deliveries SET state = $3, next_at = $4, leased_until = '-infinity',
				last_status = $5, last_error = $6, finished_at = $7
			WHERE id = $1 AND attempts = $2 AND state = 'pending'`,
			j.ID, j.Attempt, r.State, next, r.Status, r.Error, finished); err != nil {
			return err
		}
		if r.State != "done" {
			_, err := tx.Exec(ctx, `UPDATE subscriptions SET failing_since = coalesce(failing_since, $2) WHERE id = $1`, subID, now)
			return err
		}
		// The receiver is back: do not make the rest wait out their long pauses.
		tag, err := tx.Exec(ctx, `UPDATE subscriptions SET failing_since = NULL WHERE id = $1 AND failing_since IS NOT NULL`, subID)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE deliveries SET next_at = $2 WHERE subscription_id = $1 AND state = 'pending' AND next_at > $2`, subID, now)
		return err
	})
	if err == nil {
		crash.Point("after-finish")
	}
	return err
}

// Delivery is one row of a subscription's history.
type Delivery struct {
	ID         int64      `json:"id"`
	NoticeSeq  int64      `json:"notice_seq"`
	Title      string     `json:"title"`
	AlertType  string     `json:"alert_type"`
	Followed   bool       `json:"followed"`
	State      string     `json:"state"`
	Attempts   int        `json:"attempts"`
	NextAt     *time.Time `json:"next_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	LastStatus int        `json:"last_status,omitempty"`
	LastError  string     `json:"last_error,omitempty"`
}

// has returns ErrNotFound if the query finds nothing.
func (s *Store) has(ctx context.Context, query string, args ...any) error {
	var one int
	err := s.pool.QueryRow(ctx, query, args...).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// Deliveries lists a subscription's history, newest first.
func (s *Store) Deliveries(ctx context.Context, who Who, subID, state string, limit int) ([]Delivery, error) {
	if err := s.has(ctx, `SELECT 1 FROM subscriptions WHERE `+mine+` AND id = $3`, who.args(subID)...); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `SELECT d.id, d.notice_seq, n.title, n.alert_type, d.followed, d.state, d.attempts,
			CASE WHEN d.state = 'pending' THEN d.next_at END, d.created_at, d.finished_at, d.last_status, d.last_error
		FROM deliveries d JOIN notices n ON n.seq = d.notice_seq
		WHERE d.subscription_id = $1 AND ($2 = '' OR d.state = $2) ORDER BY d.id DESC LIMIT $3`, subID, state, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (d Delivery, err error) {
		err = r.Scan(&d.ID, &d.NoticeSeq, &d.Title, &d.AlertType, &d.Followed, &d.State, &d.Attempts, &d.NextAt, &d.CreatedAt, &d.FinishedAt, &d.LastStatus, &d.LastError)
		return d, err
	})
}

// Try is one attempt at a delivery.
type Try struct {
	N      int       `json:"n"`
	At     time.Time `json:"at"`
	TookMS int       `json:"took_ms"`
	Status int       `json:"status"`
	Error  string    `json:"error,omitempty"`
}

// Tries lists every attempt at a delivery.
func (s *Store) Tries(ctx context.Context, who Who, id int64) ([]Try, error) {
	if err := s.has(ctx, `SELECT 1 FROM deliveries d JOIN subscriptions s ON s.id = d.subscription_id WHERE `+mine+` AND d.id = $3`, who.args(id)...); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT n, at, took_ms, status, error FROM attempts WHERE delivery_id = $1 ORDER BY n`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (t Try, err error) {
		err = r.Scan(&t.N, &t.At, &t.TookMS, &t.Status, &t.Error)
		return t, err
	})
}

// SendAgain queues a finished delivery once more, with a fresh 24 hours.
func (s *Store) SendAgain(ctx context.Context, who Who, id int64, now time.Time) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var state string
		err := tx.QueryRow(ctx, `SELECT d.state FROM deliveries d JOIN subscriptions s ON s.id = d.subscription_id
			WHERE `+mine+` AND d.id = $3 FOR UPDATE OF d`, who.args(id)...).Scan(&state)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if state == "pending" {
			_, err = tx.Exec(ctx, `UPDATE deliveries SET next_at = $2 WHERE id = $1`, id, now)
		} else {
			_, err = tx.Exec(ctx, `UPDATE deliveries SET state = 'pending', next_at = $2, give_up_at = $3, finished_at = NULL WHERE id = $1`, id, now, now.Add(GiveUpAfter))
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `SELECT pg_notify($1, 'again')`, Channel)
		return err
	})
}

// Counts are totals for the status page.
type Counts struct {
	Notices     int64 `json:"notices"`
	Unreadable  int64 `json:"unreadable"`
	Waiting     int64 `json:"deliveries_waiting"`
	Done        int64 `json:"deliveries_done"`
	Dead        int64 `json:"deliveries_dead"`
	OldestWaitS int64 `json:"oldest_waiting_seconds"`
}

// Count adds everything up.
func (s *Store) Count(ctx context.Context, now time.Time) (c Counts, err error) {
	err = s.pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE parse_error <> '') FROM notices`).Scan(&c.Notices, &c.Unreadable)
	if err != nil {
		return c, err
	}
	err = s.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state = 'pending'), count(*) FILTER (WHERE state = 'done'),
		count(*) FILTER (WHERE state = 'dead'),
		coalesce(extract(epoch FROM $1 - min(created_at) FILTER (WHERE state = 'pending')), 0)::bigint FROM deliveries`, now).
		Scan(&c.Waiting, &c.Done, &c.Dead, &c.OldestWaitS)
	return c, err
}
