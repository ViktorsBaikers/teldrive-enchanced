-- name: CreateDatabaseCopySettings :exec
INSERT INTO /* TEMPLATE: schema */database_copy_settings (private_key_ciphertext)
VALUES (sqlc.arg(private_key_ciphertext))
ON CONFLICT (singleton) DO NOTHING;

-- name: GetDatabaseCopySettings :one
SELECT * FROM /* TEMPLATE: schema */database_copy_settings;

-- name: UpdateDatabaseCopySettings :one
-- Another address is another machine: its host key has to be seen by a test first.
-- Another user or folder needs a test too, but the machine stays known.
UPDATE /* TEMPLATE: schema */database_copy_settings
SET enabled = sqlc.arg(enabled),
    minute_of_day = sqlc.arg(minute_of_day),
    host = sqlc.arg(host),
    port = sqlc.arg(port),
    username = sqlc.arg(username),
    folder = sqlc.arg(folder),
    host_key = CASE WHEN host = sqlc.arg(host) AND port = sqlc.arg(port) THEN host_key END,
    tested_at = CASE WHEN host = sqlc.arg(host) AND port = sqlc.arg(port)
        AND username = sqlc.arg(username) AND folder = sqlc.arg(folder) THEN tested_at END,
    password_ciphertext = COALESCE(sqlc.narg(password_ciphertext), password_ciphertext),
    updated_at = now()
RETURNING *;

-- name: RecordDatabaseCopyTest :execrows
-- Changes nothing if the settings are no longer those that were tested.
UPDATE /* TEMPLATE: schema */database_copy_settings
SET host_key = sqlc.arg(host_key), tested_at = now()
WHERE host = sqlc.arg(host) AND port = sqlc.arg(port) AND username = sqlc.arg(username) AND folder = sqlc.arg(folder)
    AND (host_key IS NULL OR host_key = sqlc.arg(host_key));

-- name: ForgetDatabaseCopyHostKey :exec
UPDATE /* TEMPLATE: schema */database_copy_settings
SET host_key = NULL, tested_at = NULL, enabled = FALSE, updated_at = now();

-- name: InsertDatabaseCopyRun :one
INSERT INTO /* TEMPLATE: schema */database_copy_runs (id, scheduled, file_name)
VALUES (sqlc.arg(id), sqlc.arg(scheduled), sqlc.arg(file_name))
RETURNING *;

-- name: FinishDatabaseCopyRun :exec
UPDATE /* TEMPLATE: schema */database_copy_runs
SET state = sqlc.arg(state), finished_at = now(), size_bytes = sqlc.narg(size_bytes),
    row_count = sqlc.narg(row_count), error_code = sqlc.narg(error_code), error_message = sqlc.narg(error_message)
WHERE id = sqlc.arg(id) AND state = 'running';

-- name: InterruptDatabaseCopyRuns :exec
UPDATE /* TEMPLATE: schema */database_copy_runs
SET state = 'failed', finished_at = now(), error_code = 'interrupted'
WHERE state = 'running';

-- name: GetDatabaseTime :one
SELECT now()::timestamptz AS now;

-- name: ListDatabaseCopyRuns :many
-- A run in the future was dated by a clock that was wrong. It must not hide the newer ones.
SELECT * FROM /* TEMPLATE: schema */database_copy_runs
ORDER BY started_at > now(), started_at DESC, id LIMIT sqlc.arg(page_size);

-- name: GetLastGoodDatabaseCopyRun :one
SELECT * FROM /* TEMPLATE: schema */database_copy_runs
WHERE state = 'succeeded' ORDER BY started_at > now(), started_at DESC LIMIT 1;

-- name: GetRestoreHold :one
SELECT * FROM /* TEMPLATE: schema */restore_hold;

-- name: ReleaseRestoreHold :one
DELETE FROM /* TEMPLATE: schema */restore_hold RETURNING *;
