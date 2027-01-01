package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// MaxReceivers is how many receivers one account can have.
const MaxReceivers = 5

var (
	// ErrTooMany means the account has as many receivers as it may have.
	ErrTooMany = errors.New("too many receivers")
	// ErrRemoved means the account has been deleted.
	ErrRemoved = errors.New("this account is gone")
)

// Who is asking. Everybody finds only their own receivers, and somebody
// else's look as if they did not exist. The operator, who runs the relay,
// finds all of them. The zero value is nobody.
type Who struct {
	Owner    string
	Operator bool
}

// mine is the condition that goes with Who.args, which fills $1 and $2. Use it
// in every query that serves a request about receivers.
const mine = `($1::boolean OR (owner = $2::text AND $2::text <> ''))`

func (w Who) args(more ...any) []any { return append([]any{w.Operator, w.Owner}, more...) }

// lockForOwner makes changes to one account wait for each other.
func lockForOwner(ctx context.Context, tx pgx.Tx, owner string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, hashtext($2))`, int32(lockOwner), owner)
	return err
}

// mayAdd says whether the account can have one more receiver. The answer holds
// until the transaction ends.
func mayAdd(ctx context.Context, tx pgx.Tx, who Who) error {
	if who.Operator {
		return nil
	}
	if who.Owner == "" {
		return ErrRemoved
	}
	if err := lockForOwner(ctx, tx, who.Owner); err != nil {
		return err
	}
	var removed bool
	var n int
	err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM removed_owners WHERE owner = $1), (SELECT count(*) FROM subscriptions WHERE owner = $1)`,
		who.Owner).Scan(&removed, &n)
	switch {
	case err != nil:
		return err
	case removed:
		return ErrRemoved
	case n >= MaxReceivers:
		return ErrTooMany
	}
	return nil
}

// RemoveOwner deletes everything an account has here, and keeps anybody who
// still holds a pass for it from adding more.
func (s *Store) RemoveOwner(ctx context.Context, owner string, now time.Time) error {
	if owner == "" {
		return ErrNotFound // these are the operator's
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockForOwner(ctx, tx, owner); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO removed_owners (owner, removed_at) VALUES ($1, $2) ON CONFLICT DO NOTHING`, owner, now); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM subscriptions WHERE owner = $1`, owner)
		return err
	})
}
