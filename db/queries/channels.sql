-- name: ListChannels :many
SELECT *
FROM /* TEMPLATE: schema */channels
WHERE user_id = sqlc.arg(user_id)
  AND (
    sqlc.narg(after_created_at)::timestamptz IS NULL
    OR (created_at, channel_id) < (
      sqlc.narg(after_created_at)::timestamptz,
      sqlc.narg(after_channel_id)::bigint
    )
  )
ORDER BY created_at DESC, channel_id DESC
LIMIT sqlc.arg(page_size);

-- name: GetChannelForUser :one
SELECT *
FROM /* TEMPLATE: schema */channels
WHERE user_id = sqlc.arg(user_id)
  AND channel_id = sqlc.arg(channel_id);

-- name: GetSelectedChannel :one
SELECT *
FROM /* TEMPLATE: schema */channels
WHERE user_id = sqlc.arg(user_id)
  AND selected
  AND NOT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */channel_deletion_intents gate
    WHERE gate.channel_id = channels.channel_id
  );

-- name: CreateChannel :one
INSERT INTO /* TEMPLATE: schema */channels (
    channel_id,
    user_id,
    name,
    selected
) SELECT
    sqlc.arg(channel_id),
    sqlc.arg(user_id),
    sqlc.arg(name),
    FALSE
WHERE NOT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */channel_deletion_intents
    WHERE channel_id = sqlc.arg(channel_id)
)
RETURNING *;

-- name: ClearSelectedChannel :exec
UPDATE /* TEMPLATE: schema */channels
SET selected = FALSE,
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND selected;

-- name: SelectChannel :one
UPDATE /* TEMPLATE: schema */channels
SET selected = TRUE,
    updated_at = now()
WHERE channels.user_id = sqlc.arg(user_id)
  AND channels.channel_id = sqlc.arg(channel_id)
  AND NOT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */channel_deletion_intents gate
    WHERE gate.channel_id = channels.channel_id
  )
RETURNING *;

-- name: UpdateChannelHealth :one
UPDATE /* TEMPLATE: schema */channels
SET health = sqlc.arg(health),
    last_checked_at = now(),
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND channel_id = sqlc.arg(channel_id)
RETURNING *;

-- name: DeleteChannelRegistrationsForIntent :execrows
DELETE FROM /* TEMPLATE: schema */channels
WHERE channel_id = sqlc.arg(channel_id)::bigint
  AND EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */channel_deletion_intents gate
    WHERE gate.channel_id = sqlc.arg(channel_id)::bigint
      AND gate.intent_id = sqlc.arg(intent_id)::uuid AND gate.state = 'deleted'
  );

-- name: DeleteChannelRegistration :execrows
DELETE FROM /* TEMPLATE: schema */channels
WHERE user_id = sqlc.arg(user_id)::bigint AND channel_id = sqlc.arg(channel_id)::bigint;

-- name: IsChannelRegistered :one
SELECT EXISTS (
    SELECT 1 FROM /* TEMPLATE: schema */channels WHERE channel_id = sqlc.arg(channel_id)::bigint
)::boolean AS registered;

-- Nothing ever settles an unresolved receipt without a message ID. Once its upload or copy
-- has ended, a message it may have left cannot become part of a file, so it protects nothing.
-- name: HasChannelDeletionProtection :one
SELECT (
    EXISTS (SELECT 1 FROM /* TEMPLATE: schema */channels
            WHERE channel_id = sqlc.arg(channel_id)::bigint AND selected)
    OR EXISTS (SELECT 1 FROM /* TEMPLATE: schema */file_parts
               WHERE channel_id = sqlc.arg(channel_id)::bigint)
    OR EXISTS (SELECT 1 FROM /* TEMPLATE: schema */upload_parts p
               JOIN /* TEMPLATE: schema */upload_sessions s ON s.id = p.upload_id
               WHERE p.channel_id = sqlc.arg(channel_id)::bigint
                 AND (p.message_id IS NOT NULL OR s.state NOT IN ('aborted','expired')
                   OR p.lease_expires_at > clock_timestamp()))
    OR EXISTS (SELECT 1 FROM /* TEMPLATE: schema */remote_write_receipts r
               WHERE r.channel_id = sqlc.arg(channel_id)::bigint
                 AND r.row_kind = 'message_attempt' AND r.state <> 'deleted'
                 AND (r.state <> 'unresolved' OR r.message_id IS NOT NULL
                   OR EXISTS (SELECT 1 FROM /* TEMPLATE: schema */upload_sessions s
                              WHERE s.id = r.upload_id AND s.state IN ('open','completing'))
                   OR EXISTS (SELECT 1 FROM /* TEMPLATE: schema */remote_write_receipts op
                              WHERE op.id = r.operation_id AND op.terminal_at IS NULL AND op.published_at IS NULL)))
)::boolean AS protected;

-- name: ListBots :many
SELECT *
FROM /* TEMPLATE: schema */bots
WHERE user_id = sqlc.arg(user_id)
  AND (
    sqlc.narg(after_created_at)::timestamptz IS NULL
    OR (created_at, bot_id) < (
      sqlc.narg(after_created_at)::timestamptz,
      sqlc.narg(after_bot_id)::bigint
    )
  )
ORDER BY created_at DESC, bot_id DESC
LIMIT sqlc.arg(page_size);

-- name: InsertPendingBots :many
INSERT INTO /* TEMPLATE: schema */bots AS bot (
    bot_id, user_id, token_ciphertext, enabled
)
SELECT input.bot_id, sqlc.arg(user_id), decode(input.token_ciphertext, 'base64'), false
FROM jsonb_to_recordset(sqlc.arg(bots)::jsonb) AS input(
    bot_id bigint, token_ciphertext text
)
ON CONFLICT (user_id, bot_id) DO UPDATE
SET token_ciphertext = EXCLUDED.token_ciphertext,
    session = NULL, -- a session of the old token would hide that the new one does not work
    last_error = NULL,
    retry_after = NULL,
    updated_at = now()
WHERE NOT bot.enabled
RETURNING bot.*;

-- name: GetBot :one
SELECT *
FROM /* TEMPLATE: schema */bots
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id);

-- name: ListBotIDs :many
SELECT bot_id
FROM /* TEMPLATE: schema */bots
WHERE user_id = sqlc.arg(user_id)
ORDER BY bot_id;

-- name: ListBotTokens :many
SELECT user_id, bot_id, token_ciphertext
FROM /* TEMPLATE: schema */bots
ORDER BY user_id, bot_id;

-- name: ActivateBot :one
UPDATE /* TEMPLATE: schema */bots
SET username = sqlc.arg(username),
    enabled = TRUE,
    consecutive_failures = 0,
    last_error = NULL,
    retry_after = NULL,
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id)
RETURNING *;

-- A bot that works stays on, unless Telegram rejected its token.
-- name: MarkBotProvisionFailure :execrows
UPDATE /* TEMPLATE: schema */bots
SET enabled = enabled AND NOT sqlc.arg(token_rejected)::boolean,
    consecutive_failures = consecutive_failures + 1,
    last_error = sqlc.arg(last_error),
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id);

-- Keeps the channels that the new report does not name. A run answers for the whole bot, so an older
-- error goes: a last_error is never older than the report of a run.
-- name: RecordBotProvision :exec
UPDATE /* TEMPLATE: schema */bots AS bot
SET last_error = CASE WHEN input.report ? 'jobId' THEN NULL ELSE bot.last_error END,
    provision_report = input.report || jsonb_build_object('channels',
        COALESCE(bot.provision_report->'channels', '{}'::jsonb) || COALESCE(input.report->'channels', '{}'::jsonb))
FROM jsonb_to_recordset(sqlc.arg(reports)::jsonb) AS input(bot_id bigint, report jsonb)
WHERE bot.user_id = sqlc.arg(user_id)
  AND bot.bot_id = input.bot_id;

-- name: DeleteBot :execrows
DELETE FROM /* TEMPLATE: schema */bots
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id);

-- name: ListEnabledBots :many
SELECT *
FROM /* TEMPLATE: schema */bots
WHERE user_id = sqlc.arg(user_id)
  AND enabled
ORDER BY bot_id;

-- Each transfer asks for this list, so it leaves out what only the page of the bots needs.
-- name: ListUploadEligibleBots :many
SELECT bot_id, user_id, token_ciphertext, session
FROM /* TEMPLATE: schema */bots
WHERE user_id = sqlc.arg(user_id)
  AND enabled
  AND (retry_after IS NULL OR retry_after <= now())
ORDER BY bot_id;

-- Downloads use the first N enabled bots; a bot that is backing off leaves a
-- gap instead of letting a bot beyond N take its place.
-- name: ListDownloadEligibleBots :many
SELECT download_bot.bot_id, download_bot.user_id, download_bot.token_ciphertext, download_bot.session
FROM (
    SELECT bot_id, user_id, token_ciphertext, session, retry_after
    FROM /* TEMPLATE: schema */bots
    WHERE user_id = sqlc.arg(user_id)
      AND enabled
    ORDER BY bot_id
    LIMIT sqlc.arg(download_bots)::int
) AS download_bot
WHERE download_bot.retry_after IS NULL OR download_bot.retry_after <= now()
ORDER BY download_bot.bot_id;

-- name: NextBotSelectionValue :one
INSERT INTO /* TEMPLATE: schema */bot_selection_counters (
    user_id,
    operation,
    next_value
) VALUES (
    sqlc.arg(user_id),
    sqlc.arg(operation),
    1
)
ON CONFLICT (user_id, operation) DO UPDATE
SET next_value = /* TEMPLATE: schema */bot_selection_counters.next_value + 1,
    updated_at = now()
RETURNING (next_value - 1)::bigint AS selection_value;
-- name: CountChannelReferences :one
SELECT (
    (SELECT count(*) FROM /* TEMPLATE: schema */file_parts fp WHERE fp.channel_id = sqlc.arg(target_channel_id)) +
    (SELECT count(*) FROM /* TEMPLATE: schema */upload_parts up WHERE up.channel_id = sqlc.arg(target_channel_id))
)::bigint AS reference_count;

-- name: CountChannelStoredMessages :one
-- Each table names a message once (unique indexes), so only messages in both need care.
SELECT (
    (SELECT count(*) FROM /* TEMPLATE: schema */file_parts fp WHERE fp.channel_id = sqlc.arg(target_channel_id)) +
    (SELECT count(*) FROM /* TEMPLATE: schema */upload_parts up
     WHERE up.channel_id = sqlc.arg(target_channel_id)
       AND up.message_id IS NOT NULL
       AND NOT EXISTS (
         SELECT 1 FROM /* TEMPLATE: schema */file_parts fp
         WHERE fp.channel_id = up.channel_id AND fp.message_id = up.message_id
       ))
)::bigint AS stored_messages;

-- Message numbers rise with time, so this is when the channel got its part after so many earlier ones.
-- name: GetChannelPartTime :one
SELECT created_at
FROM /* TEMPLATE: schema */file_parts
WHERE channel_id = sqlc.arg(channel_id)
ORDER BY message_id
OFFSET sqlc.arg(earlier)
LIMIT 1;

-- name: ListChannelsForOrphanCleanup :many
SELECT *
FROM /* TEMPLATE: schema */channels
ORDER BY user_id, channel_id;

-- name: ListChannelReferencedParts :many
SELECT fp.message_id::bigint AS message_id, f.id AS file_id, f.name AS file_name, f.size AS file_size,
    (fp.lost_at IS NOT NULL AND (fp.damaged_offset IS NULL OR NOT fp.lost_confirmed))::boolean AS lost
FROM /* TEMPLATE: schema */file_parts fp
JOIN /* TEMPLATE: schema */files f ON f.id = fp.file_id
WHERE fp.channel_id = sqlc.arg(target_channel_id)
  AND f.user_id = sqlc.arg(target_user_id)
  AND f.status = 'active'
ORDER BY f.name, fp.message_id;

-- The first loss of a part sets lost_at, one at least an hour later confirms it. A message that is
-- there again takes both back, unless its content is damaged. Damage is always confirmed: an offset
-- without that is left over from version 1.0.4, which does not know it, and goes with the next change.
-- name: SetPartsLost :exec
UPDATE /* TEMPLATE: schema */file_parts
SET lost_at = CASE WHEN sqlc.arg(lost)::boolean THEN COALESCE(lost_at, now()) END,
    lost_confirmed = sqlc.arg(lost)::boolean AND lost_at IS NOT NULL,
    damaged_offset = NULL
WHERE channel_id = sqlc.arg(channel_id)
  AND message_id = ANY(sqlc.arg(message_ids)::bigint[])
  AND (damaged_offset IS NULL OR NOT lost_confirmed)
  AND CASE WHEN sqlc.arg(lost)::boolean
      THEN lost_at IS NULL OR (NOT lost_confirmed AND lost_at <= now() - interval '1 hour')
      ELSE lost_at IS NOT NULL END;

-- One failed read has proven the damage, so the file is on the list at once. The first damaged place counts.
-- name: SetPartDamaged :exec
UPDATE /* TEMPLATE: schema */file_parts
SET lost_at = COALESCE(lost_at, now()),
    lost_confirmed = true,
    damaged_offset = LEAST(CASE WHEN lost_confirmed THEN damaged_offset END, sqlc.arg(damaged_offset)::bigint)
WHERE channel_id = sqlc.arg(channel_id)
  AND message_id = sqlc.arg(message_id)
  AND (damaged_offset IS NULL OR damaged_offset > sqlc.arg(damaged_offset)::bigint OR lost_at IS NULL OR NOT lost_confirmed);

-- name: ClearPartDamaged :exec
UPDATE /* TEMPLATE: schema */file_parts
SET lost_at = NULL, lost_confirmed = false, damaged_offset = NULL
WHERE file_id = sqlc.arg(file_id)
  AND part_no = sqlc.arg(part_no)
  AND damaged_offset = sqlc.arg(damaged_offset)::bigint;

-- In random order: one check may not have the time for all of them.
-- name: ListDamagedParts :many
SELECT f.user_id, p.file_id, p.part_no, p.damaged_offset::bigint AS damaged_offset
FROM /* TEMPLATE: schema */file_parts p
JOIN /* TEMPLATE: schema */files f ON f.id = p.file_id
WHERE p.lost_at IS NOT NULL -- for the index
  AND p.lost_confirmed
  AND p.damaged_offset IS NOT NULL
  AND f.status = 'active'
ORDER BY random();

-- A channel that cannot be read says nothing about its messages.
-- name: ListLostParts :many
SELECT f.user_id, p.channel_id, array_agg(DISTINCT p.message_id)::bigint[] AS message_ids
FROM /* TEMPLATE: schema */file_parts p
JOIN /* TEMPLATE: schema */files f ON f.id = p.file_id
JOIN /* TEMPLATE: schema */channels c ON c.user_id = f.user_id AND c.channel_id = p.channel_id
WHERE p.lost_at IS NOT NULL
  AND (p.damaged_offset IS NULL OR NOT p.lost_confirmed)
  AND f.status = 'active'
  AND c.health <> 'degraded'
GROUP BY f.user_id, p.channel_id
ORDER BY f.user_id, p.channel_id;

-- Parts of files that were completed one hour, one day or seven days before a moment after since, up to
-- until. due_at is that moment, the last one if there are several. Those due at since itself come only
-- with a message above after_id. A file is never older than its parts in updated_at, which has the index.
-- name: ListNewFileParts :many
SELECT fp.message_id::bigint AS message_id, fp.file_id, fp.created_at, due.at::timestamptz AS due_at
FROM /* TEMPLATE: schema */file_parts fp
JOIN /* TEMPLATE: schema */files f ON f.id = fp.file_id
CROSS JOIN LATERAL (
    SELECT fp.created_at + CASE
        WHEN fp.created_at <= sqlc.arg(until)::timestamptz - interval '168 hours' THEN interval '168 hours'
        WHEN fp.created_at <= sqlc.arg(until)::timestamptz - interval '24 hours' THEN interval '24 hours'
        ELSE interval '1 hour' END AS at
) due
WHERE f.kind = 'file'
  AND f.user_id = sqlc.arg(user_id)
  AND f.updated_at >= sqlc.arg(since)::timestamptz - interval '168 hours'
  AND f.status = 'active'
  AND fp.channel_id = sqlc.arg(channel_id)
  AND fp.lost_at IS NULL
  AND fp.created_at <= sqlc.arg(until)::timestamptz - interval '1 hour'
  AND (due.at, fp.message_id) > (sqlc.arg(since)::timestamptz, sqlc.arg(after_id)::bigint)
ORDER BY due.at, fp.message_id;

-- name: UpsertDiscoveredChannels :many
INSERT INTO /* TEMPLATE: schema */channels AS channel (
    channel_id, user_id, name, selected, health
)
SELECT input.channel_id, sqlc.arg(user_id), input.name, false, 'unknown'
FROM jsonb_to_recordset(sqlc.arg(channels)::jsonb) AS input(
    channel_id bigint, name text
)
WHERE NOT EXISTS (
    SELECT 1
    FROM jsonb_to_recordset(sqlc.arg(channels)::jsonb) AS requested(channel_id bigint, name text)
    JOIN /* TEMPLATE: schema */channel_deletion_intents gate ON gate.channel_id = requested.channel_id
)
ON CONFLICT (user_id, channel_id) DO UPDATE
SET name = EXCLUDED.name,
    updated_at = now()
RETURNING channel.*;

-- name: UpdateBotSession :execrows
UPDATE /* TEMPLATE: schema */bots
SET session = sqlc.arg(session),
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id);

-- name: MarkBotUploadSuccess :execrows
UPDATE /* TEMPLATE: schema */bots
SET consecutive_failures = 0,
    last_error = NULL,
    last_used_at = now(),
    retry_after = NULL,
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id);

-- name: MarkBotFailure :execrows
UPDATE /* TEMPLATE: schema */bots
SET consecutive_failures = consecutive_failures + 1,
    last_error = left(sqlc.arg(last_error), 1000),
    retry_after = now() + interval '30 seconds',
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id);

-- No row means that it was off already: of several uploads that meet the answer, one reports it.
-- name: MarkBotTokenRevoked :execrows
UPDATE /* TEMPLATE: schema */bots
SET enabled = FALSE,
    consecutive_failures = consecutive_failures + 1,
    last_error = left(sqlc.arg(last_error), 1000),
    retry_after = NULL,
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id)
  AND enabled;

-- name: ListBotsForHealthCheck :many
SELECT user_id, bot_id
FROM /* TEMPLATE: schema */bots
WHERE enabled
  AND (user_id, bot_id) > (sqlc.arg(after_user_id)::bigint, sqlc.arg(after_bot_id)::bigint)
ORDER BY user_id, bot_id
LIMIT sqlc.arg(page_size);

-- A bot can be renamed, and one from a version 1 database has no name yet.
-- name: UpdateBotUsername :execrows
UPDATE /* TEMPLATE: schema */bots
SET username = sqlc.arg(username),
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id)
  AND username IS DISTINCT FROM sqlc.arg(username);

-- name: DisableUnhealthyBot :execrows
UPDATE /* TEMPLATE: schema */bots
SET enabled = FALSE,
    consecutive_failures = consecutive_failures + 1,
    last_error = left(sqlc.arg(last_error), 1000),
    retry_after = NULL,
    updated_at = now()
WHERE user_id = sqlc.arg(user_id)
  AND bot_id = sqlc.arg(bot_id)
  AND enabled
  AND token_ciphertext = sqlc.arg(token_ciphertext);
