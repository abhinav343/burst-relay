-- +goose Up
-- An empty owner is the person who runs the relay. The defaults are for the
-- version before this one, which only that person could add receivers with.
ALTER TABLE subscriptions ADD COLUMN owner text NOT NULL DEFAULT '';
ALTER TABLE subscriptions ADD COLUMN confirmed_at timestamptz DEFAULT now();
CREATE INDEX subscriptions_owner ON subscriptions (owner);

-- Accounts that were deleted. Somebody may still hold a pass for one.
CREATE TABLE removed_owners (
    owner      text PRIMARY KEY,
    removed_at timestamptz NOT NULL
);
