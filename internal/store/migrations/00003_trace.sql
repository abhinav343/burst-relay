-- +goose Up
-- Where the trace of an alert begins, for the relay that sends it later. With a
-- fixed default PostgreSQL does not write the table anew, so this takes no time.
-- It does have to wait for whoever reads the table, and everybody else would
-- wait behind it, so it gives up soon. The relay then tries again.
SET LOCAL lock_timeout = '5s';
ALTER TABLE notices ADD COLUMN traceparent text NOT NULL DEFAULT '';
