-- +goose Up

-- The daily copy of the database on another machine: one row, made when it is first needed.
-- file_id marks the copies of this installation. Only files with it are ever removed, and a
-- restore gives a new one, so that a restored copy never removes the copies it came from.
CREATE TABLE /* TEMPLATE: schema */database_copy_settings (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    minute_of_day SMALLINT NOT NULL DEFAULT 180 CHECK (minute_of_day BETWEEN 0 AND 1439),
    host TEXT NOT NULL DEFAULT '',
    port INTEGER NOT NULL DEFAULT 22 CHECK (port BETWEEN 1 AND 65535),
    username TEXT NOT NULL DEFAULT '',
    folder TEXT NOT NULL DEFAULT '',
    host_key TEXT,
    tested_at TIMESTAMPTZ, -- the last good test of this machine and folder, with a trusted host key
    private_key_ciphertext BYTEA NOT NULL,
    password_ciphertext BYTEA,
    file_id TEXT NOT NULL DEFAULT left(gen_random_uuid()::text, 8) CHECK (file_id ~ '^[0-9a-f]{8}$'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (NOT enabled OR (host <> '' AND username <> '' AND folder <> ''
        AND host_key IS NOT NULL AND tested_at IS NOT NULL AND password_ciphertext IS NOT NULL))
);

CREATE TABLE /* TEMPLATE: schema */database_copy_runs (
    id UUID PRIMARY KEY,
    scheduled BOOLEAN NOT NULL,
    state TEXT NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'succeeded', 'failed')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    file_name TEXT NOT NULL,
    size_bytes BIGINT,
    row_count BIGINT,
    error_code TEXT CHECK (error_code ~ '^[a-z][a-z0-9_]{0,63}$'),
    error_message TEXT,
    CHECK ((state = 'running') = (finished_at IS NULL)),
    CHECK (state <> 'failed' OR error_code IS NOT NULL)
);

CREATE INDEX database_copy_runs_started_idx ON /* TEMPLATE: schema */database_copy_runs (started_at DESC);

-- A row here keeps the background workers off, whatever the configuration says. A restored catalog
-- does not know the files uploaded after its copy, and the cleanup would delete their messages.
CREATE TABLE /* TEMPLATE: schema */restore_hold (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    copied_at TIMESTAMPTZ NOT NULL,
    restored_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down

-- An older version does not know the hold and would start the workers.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM /* TEMPLATE: schema */restore_hold) THEN
        RAISE EXCEPTION 'this database was restored from a copy and its workers are still held; run "teldrive resume-workers" first';
    END IF;
END;
$$;
-- +goose StatementEnd

DROP TABLE /* TEMPLATE: schema */restore_hold;
DROP TABLE /* TEMPLATE: schema */database_copy_runs;
DROP TABLE /* TEMPLATE: schema */database_copy_settings;
