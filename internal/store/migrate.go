package store

import (
	"context"
	"embed"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// Each file changes the tables once, in the order of its number, and the
// database remembers which ones it has had. Never edit a file that has been
// released: add the next number. A change must also suit the version of the
// relay before it, so that a bad release can be undone.
//
//go:embed migrations/*.sql
var migrations embed.FS

// migrate brings the tables up to date. Relays that start together take turns.
func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	c, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer c.Release()
	if _, err := c.Exec(ctx, `SELECT pg_advisory_lock($1)`, int64(lockMigrate)); err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := c.Exec(cctx, `SELECT pg_advisory_unlock($1)`, int64(lockMigrate)); err != nil {
			c.Conn().Close(cctx) // the lock ends with the connection
		}
	}()
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	p, err := goose.NewProvider(goose.DialectPostgres, db, files)
	if err != nil {
		return err
	}
	_, err = p.Up(ctx)
	return err
}
