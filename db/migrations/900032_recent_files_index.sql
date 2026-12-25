-- +goose Up

-- 000017 begins with user_id, and its condition holds for nearly every file. Without statistics about
-- the user (a table never analyzed, or a new user among many files) the planner expects one row and
-- takes it for lookups by id or name as well, which then read all files of the user.
-- With updated_at first and only files in it, no lookup can use it. The name stays that of 000017.
DROP INDEX IF EXISTS /* TEMPLATE: schema */files_recent_updated_idx;

CREATE INDEX files_recent_updated_idx
    ON /* TEMPLATE: schema */files (updated_at DESC, user_id)
    WHERE kind = 'file';

-- +goose Down

DROP INDEX IF EXISTS /* TEMPLATE: schema */files_recent_updated_idx;

CREATE INDEX files_recent_updated_idx
    ON /* TEMPLATE: schema */files (user_id, status, kind, updated_at DESC, id)
    WHERE status = 'active';
