-- +goose Up
-- The originals of test alerts with a large sky map, which are only kept for
-- some days. They were nearly all of the database, and the nightly backup can
-- leave out a table but not some of its rows. This step only makes the table:
-- MoveTestMaps fills it while the relay runs.
-- It has to wait for whoever is writing alerts, and the next ones would wait
-- behind it, so it gives up soon, like the step before.
SET LOCAL lock_timeout = '5s';
CREATE TABLE test_maps (
    seq bigint PRIMARY KEY REFERENCES notices,
    raw bytea NOT NULL
);
