-- name: SummarizeLostFiles :one
SELECT count(DISTINCT f.id)::bigint AS files,
    min(p.lost_at)::timestamptz AS first_at,
    max(p.lost_at)::timestamptz AS last_at,
    (array_agg(f.id ORDER BY p.lost_at DESC, f.id))[1]::uuid AS last_id,
    COALESCE((array_agg(f.name ORDER BY p.lost_at DESC, f.id))[1], '')::text AS last_name
FROM /* TEMPLATE: schema */file_parts p
JOIN /* TEMPLATE: schema */files f ON f.id = p.file_id
WHERE p.lost_at IS NOT NULL -- for the index
  AND p.lost_confirmed
  AND f.user_id = sqlc.arg(user_id)
  AND f.status = 'active';

-- An upload is stuck when it can never be completed, or when no part arrived since idle_since.
-- name: SummarizeStuckUploads :many
WITH session AS MATERIALIZED (
    SELECT s.id, s.name, s.expires_at,
        CASE WHEN s.terminal_failure_code IS NOT NULL THEN s.terminal_failure_code
             WHEN s.expires_at <= now() THEN 'expired'
             ELSE 'idle' END AS reason,
        GREATEST(s.updated_at, (
            SELECT max(p.updated_at) FROM /* TEMPLATE: schema */upload_parts p WHERE p.upload_id = s.id
        )) AS moved_at
    FROM /* TEMPLATE: schema */upload_sessions s
    WHERE s.user_id = sqlc.arg(user_id)
      AND s.state IN ('open', 'completing')
)
SELECT reason::text AS reason,
    count(*)::bigint AS uploads,
    min(CASE reason WHEN 'expired' THEN expires_at ELSE moved_at END)::timestamptz AS first_at,
    max(CASE reason WHEN 'expired' THEN expires_at ELSE moved_at END)::timestamptz AS last_at,
    (array_agg(id ORDER BY moved_at DESC, id))[1]::uuid AS last_id,
    (array_agg(name ORDER BY moved_at DESC, id))[1]::text AS last_name
FROM session
WHERE reason <> 'idle' OR moved_at < sqlc.arg(idle_since)::timestamptz
GROUP BY reason;

-- The Telegram login of a user ends with the last session.
-- name: GetLoginEnd :one
SELECT max(expires_at) FILTER (WHERE revoked_at IS NULL)::timestamptz AS ends_at,
    max(LEAST(expires_at, revoked_at))::timestamptz AS ended_at
FROM /* TEMPLATE: schema */sessions
WHERE user_id = sqlc.arg(user_id);

-- name: ListUnreadableChannels :many
SELECT channel_id, name, COALESCE(last_checked_at, updated_at)::timestamptz AS checked_at
FROM /* TEMPLATE: schema */channels
WHERE user_id = sqlc.arg(user_id)
  AND health IN ('degraded', 'unavailable')
ORDER BY channel_id
LIMIT sqlc.arg(page_size);

-- name: ListProblemNames :many
SELECT 'upload'::text AS kind, u.id::text AS id, u.name FROM /* TEMPLATE: schema */upload_sessions u
WHERE u.user_id = sqlc.arg(user_id) AND u.id = ANY(sqlc.arg(uploads)::uuid[])
UNION ALL
SELECT 'file', f.id::text, f.name FROM /* TEMPLATE: schema */files f
WHERE f.user_id = sqlc.arg(user_id) AND f.id = ANY(sqlc.arg(files)::uuid[])
UNION ALL
SELECT 'bot', b.bot_id::text, COALESCE(b.username, 'bot-' || b.bot_id) FROM /* TEMPLATE: schema */bots b
WHERE b.user_id = sqlc.arg(user_id) AND b.bot_id = ANY(sqlc.arg(bots)::bigint[])
UNION ALL
SELECT 'channel', c.channel_id::text, c.name FROM /* TEMPLATE: schema */channels c
WHERE c.user_id = sqlc.arg(user_id) AND c.channel_id = ANY(sqlc.arg(channels)::bigint[]);
