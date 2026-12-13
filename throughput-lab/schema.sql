-- One local database. Keep data ownership and commit points separate.
BEGIN;
CREATE SCHEMA IF NOT EXISTS processing;
CREATE SCHEMA IF NOT EXISTS catalog;
CREATE SCHEMA IF NOT EXISTS results;
CREATE SCHEMA IF NOT EXISTS history;

CREATE TABLE IF NOT EXISTS processing.events (
    run_id uuid NOT NULL,
    event_id uuid NOT NULL,
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    payload bytea NOT NULL CHECK (octet_length(payload) BETWEEN 1 AND 65536),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, event_id)
);

CREATE TABLE IF NOT EXISTS catalog.policies (
    policy_id text PRIMARY KEY,
    revision bigint NOT NULL CHECK (revision >= 1),
    enabled boolean NOT NULL
);
INSERT INTO catalog.policies VALUES ('synthetic', 1, true)
ON CONFLICT (policy_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS history.completions (
    run_id uuid NOT NULL,
    event_id uuid NOT NULL,
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, event_id)
);

-- Future read model. Not a second write on the synchronous admission path.
CREATE TABLE IF NOT EXISTS results.items (
    run_id uuid NOT NULL,
    event_id uuid NOT NULL,
    visible_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, event_id)
);
CREATE INDEX IF NOT EXISTS items_visible ON results.items (run_id, visible_at, event_id);
COMMIT;
