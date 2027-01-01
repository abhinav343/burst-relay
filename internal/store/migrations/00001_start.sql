-- +goose Up
CREATE TABLE IF NOT EXISTS notices (
    seq          bigserial PRIMARY KEY,
    source       text NOT NULL,
    topic        text NOT NULL,
    partition    integer NOT NULL,
    kafka_offset bigint NOT NULL,
    sha256       bytea NOT NULL,
    raw          bytea NOT NULL,
    received_at  timestamptz NOT NULL,
    published_at timestamptz,
    format       text NOT NULL,
    mission      text NOT NULL,
    instrument   text NOT NULL,
    kind         text NOT NULL,
    event_key    text NOT NULL,
    event_name   text NOT NULL,
    alert_type   text NOT NULL,
    is_test      boolean NOT NULL,
    not_a_burst  boolean NOT NULL,
    title        text NOT NULL,
    trigger_time timestamptz,
    alert_time   timestamptz,
    ra           double precision,
    dec          double precision,
    error_deg    double precision,
    containment  double precision,
    far_hz       double precision,
    has_skymap   boolean NOT NULL,
    skymap_url   text NOT NULL,
    parse_error  text NOT NULL,
    -- The hash is part of the key so that a topic that was rebuilt, and counts
    -- its offsets from zero again, is not mistaken for old alerts.
    UNIQUE (source, topic, partition, kafka_offset, sha256)
);
CREATE INDEX IF NOT EXISTS notices_event ON notices (event_key, seq) WHERE event_key <> '';

CREATE TABLE IF NOT EXISTS subscriptions (
    id            text PRIMARY KEY,
    name          text NOT NULL,
    url           text NOT NULL,
    secret        text NOT NULL,
    filter        jsonb NOT NULL,
    active        boolean NOT NULL DEFAULT true,
    paused_reason text NOT NULL DEFAULT '',
    failing_since timestamptz,
    created_at    timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS deliveries (
    id              bigserial PRIMARY KEY,
    subscription_id text NOT NULL REFERENCES subscriptions ON DELETE CASCADE,
    notice_seq      bigint NOT NULL REFERENCES notices,
    event_key       text NOT NULL,
    followed        boolean NOT NULL, -- sent because an earlier alert on the event was
    state           text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'dead')),
    attempts        integer NOT NULL DEFAULT 0,
    next_at         timestamptz NOT NULL,
    leased_until    timestamptz NOT NULL DEFAULT '-infinity',
    leased_by       text NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL,
    give_up_at      timestamptz NOT NULL,
    finished_at     timestamptz,
    last_status     integer NOT NULL DEFAULT 0,
    last_error      text NOT NULL DEFAULT '',
    UNIQUE (subscription_id, notice_seq)
);
CREATE INDEX IF NOT EXISTS deliveries_event ON deliveries (subscription_id, event_key, id);
CREATE INDEX IF NOT EXISTS deliveries_pending ON deliveries (subscription_id, id) WHERE state = 'pending';

CREATE TABLE IF NOT EXISTS attempts (
    delivery_id bigint NOT NULL REFERENCES deliveries ON DELETE CASCADE,
    n           integer NOT NULL,
    at          timestamptz NOT NULL,
    took_ms     integer NOT NULL,
    status      integer NOT NULL,
    error       text NOT NULL,
    PRIMARY KEY (delivery_id, n)
);
