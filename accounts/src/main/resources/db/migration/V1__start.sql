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

-- What must stay deleted when an older backup comes back. backup.sh carries both lists over.
CREATE TABLE removed_keys (
    id         uuid PRIMARY KEY,
    removed_at timestamptz NOT NULL
);

-- Who may not sign in any more. block.sh adds them, and deletes the rest of what they had.
CREATE TABLE blocked (
    github_id  bigint PRIMARY KEY,
    blocked_at timestamptz NOT NULL
);
