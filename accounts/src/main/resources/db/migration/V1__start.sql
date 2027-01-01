CREATE TABLE accounts (
    id         uuid PRIMARY KEY,
    github_id  bigint NOT NULL UNIQUE, -- stays the same when somebody changes their name
    name       text NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE TABLE api_keys (
    id           uuid PRIMARY KEY,
    account_id   uuid NOT NULL REFERENCES accounts ON DELETE CASCADE,
    name         text NOT NULL,
    starts       text NOT NULL,         -- so that people can tell their keys apart
    hash         bytea NOT NULL UNIQUE, -- the key itself is shown once and not kept
    created_at   timestamptz NOT NULL,
    last_used_at timestamptz
);
CREATE INDEX api_keys_account ON api_keys (account_id);
