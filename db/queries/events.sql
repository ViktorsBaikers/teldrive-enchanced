-- Ids are drawn at the insert and positions at the commit, so a transaction can commit an id
-- after a higher one. The list follows the positions and returns every event that was
-- committed after the event after_id. Rows from before the ordered stream have no position
-- and come first. An unknown after_id leaves out nothing.
-- name: ListUserEventsAfter :many
WITH resumed AS (
  SELECT COALESCE((
    SELECT cursor_event.strict_position
    FROM /* TEMPLATE: schema */user_events AS cursor_event
    WHERE cursor_event.user_id = sqlc.arg(user_id) AND cursor_event.id = sqlc.arg(after_id)
  ), 0) AS position
), legacy AS (
  SELECT event.* FROM /* TEMPLATE: schema */user_events AS event
  WHERE (SELECT position FROM resumed) = 0
    AND event.user_id = sqlc.arg(user_id)
    AND event.strict_position IS NULL
    AND event.id > sqlc.arg(after_id)
    AND (
      COALESCE(cardinality(sqlc.arg(event_types)::text[]), 0) = 0
      OR event.event_type = ANY(sqlc.arg(event_types)::text[])
    )
  ORDER BY event.id
  LIMIT sqlc.arg(event_limit)
), positioned AS (
  SELECT event.* FROM /* TEMPLATE: schema */user_events AS event
  WHERE event.owner_incarnation = (
      SELECT owner.incarnation
      FROM /* TEMPLATE: schema */event_owner_incarnations AS owner
      WHERE owner.user_id = sqlc.arg(user_id)
    )
    AND event.strict_position > (SELECT position FROM resumed)
    AND (
      COALESCE(cardinality(sqlc.arg(event_types)::text[]), 0) = 0
      OR event.event_type = ANY(sqlc.arg(event_types)::text[])
    )
  ORDER BY event.strict_position
  LIMIT sqlc.arg(event_limit)
), page AS (
  SELECT * FROM legacy UNION ALL SELECT * FROM positioned
)
SELECT id, user_id, event_type, resource_type, resource_id, generation, payload, occurred_at
FROM page
ORDER BY strict_position NULLS FIRST, id
LIMIT sqlc.arg(event_limit);

-- A client of the stream without mode=ordered drops only the list of the folder that an event
-- names and that of its parent, and an event names only the new place of a moved entry. This
-- lists what such a client has to be told besides: the folders below a folder that went to the
-- trash, came back, or got another parent or name, and the old place of an entry that got
-- another parent.
-- name: ListUserEventCompanions :many
WITH RECURSIVE page AS MATERIALIZED (
  SELECT id, resource_id, event_type, payload, location
  FROM /* TEMPLATE: schema */user_events
  WHERE user_id = sqlc.arg(user_id)::bigint
    AND id = ANY(sqlc.arg(event_ids)::bigint[])
    AND resource_type = 'file'
    AND (event_type = 'file.updated'
      OR event_type IN ('file.trashed', 'file.restored') AND payload->>'kind' = 'folder')
), below AS (
  SELECT page.id AS event_id, f.id, f.parent_id, f.name, f.status
  FROM page
  JOIN /* TEMPLATE: schema */files f ON f.parent_id = page.resource_id::uuid
  WHERE page.payload->>'kind' = 'folder' AND f.kind = 'folder'
    AND (page.event_type <> 'file.updated'
      OR page.location->'old'->'parentId' IS DISTINCT FROM page.location->'new'->'parentId'
      OR page.location->'old'->'name' IS DISTINCT FROM page.location->'new'->'name')
    AND f.user_id = sqlc.arg(user_id)::bigint
  UNION ALL
  SELECT below.event_id, f.id, f.parent_id, f.name, f.status
  FROM below
  JOIN /* TEMPLATE: schema */files f ON f.parent_id = below.id
  WHERE f.user_id = sqlc.arg(user_id)::bigint AND f.kind = 'folder'
)
SELECT below.event_id, below.id::text AS resource_id, jsonb_strip_nulls(jsonb_build_object(
    'parentId', below.parent_id, 'name', below.name, 'kind', 'folder', 'status', below.status
))::jsonb AS payload
FROM below
UNION ALL
SELECT page.id, page.resource_id::text, jsonb_strip_nulls((page.location->'old') || jsonb_build_object('status', page.payload->'status'))::jsonb
FROM page
WHERE page.event_type = 'file.updated'
  AND page.location->'old'->'parentId' IS DISTINCT FROM page.location->'new'->'parentId';

-- name: GetUserEventCursorState :one
SELECT
    EXISTS (
        SELECT 1
        FROM /* TEMPLATE: schema */user_events AS cursor_event
        WHERE cursor_event.user_id = sqlc.arg(cursor_user_id)
          AND cursor_event.id = sqlc.arg(after_id)
    ) AS cursor_exists,
    COALESCE(MIN(event_rows.id), 0)::bigint AS oldest_id,
    COALESCE(MAX(event_rows.id), 0)::bigint AS newest_id,
    COALESCE((
        SELECT latest.id
        FROM /* TEMPLATE: schema */user_events AS latest
        WHERE latest.owner_incarnation = (
              SELECT owner.incarnation
              FROM /* TEMPLATE: schema */event_owner_incarnations AS owner
              WHERE owner.user_id = sqlc.arg(cursor_user_id)
          )
          AND latest.strict_position IS NOT NULL
        ORDER BY latest.strict_position DESC
        LIMIT 1
    ), 0)::bigint AS latest_id,
    COALESCE((
        SELECT stream_state.last_event_id
        FROM /* TEMPLATE: schema */user_event_stream_state AS stream_state
        WHERE stream_state.user_id = sqlc.arg(cursor_user_id)
    ), 0)::bigint AS last_event_id
FROM /* TEMPLATE: schema */user_events AS event_rows
WHERE event_rows.user_id = sqlc.arg(cursor_user_id);

-- name: InsertUserEvent :one
INSERT INTO /* TEMPLATE: schema */user_events (
    user_id, event_type, resource_type, resource_id, generation, payload
) VALUES (
    sqlc.arg(user_id),
    sqlc.arg(event_type),
    sqlc.arg(resource_type),
    sqlc.narg(resource_id),
    sqlc.narg(generation),
    sqlc.arg(payload)
)
RETURNING id, user_id, event_type, resource_type, resource_id, generation, payload, occurred_at;

-- name: DeleteUserEventsBefore :execrows
DELETE FROM /* TEMPLATE: schema */user_events
WHERE id IN (
    SELECT expired.id
    FROM /* TEMPLATE: schema */user_events AS expired
    WHERE expired.occurred_at < sqlc.arg(cutoff)
    ORDER BY expired.occurred_at, expired.id
    LIMIT sqlc.arg(event_limit)
    FOR UPDATE SKIP LOCKED
);

-- name: GetEventOwnerIncarnation :one
SELECT incarnation
FROM /* TEMPLATE: schema */event_owner_incarnations
WHERE user_id = sqlc.arg(user_id);

-- name: GetOrderedEventState :one
SELECT
    allocator.stream_epoch,
    owner.incarnation AS owner_incarnation,
    COALESCE(state.high, 0)::bigint AS high,
    COALESCE(state.floor, 0)::bigint AS floor
FROM /* TEMPLATE: schema */event_stream_allocator AS allocator
JOIN /* TEMPLATE: schema */event_owner_incarnations AS owner
    ON owner.user_id = sqlc.arg(user_id)
LEFT JOIN /* TEMPLATE: schema */event_owner_stream_state AS state
    ON state.owner_incarnation = owner.incarnation
WHERE allocator.id = 1;

-- name: ListOrderedUserEvents :many
SELECT
    id, strict_position, event_type, resource_type, resource_id,
    generation, payload, location, occurred_at
FROM /* TEMPLATE: schema */user_events
WHERE owner_incarnation = sqlc.arg(owner_incarnation)
  AND strict_position > sqlc.arg(after_position)
  AND strict_position <= sqlc.arg(high)
  AND (
    COALESCE(cardinality(sqlc.arg(event_types)::text[]), 0) = 0
    OR event_type = ANY(sqlc.arg(event_types)::text[])
  )
  AND location->'covered' IS NULL
ORDER BY strict_position
LIMIT sqlc.arg(event_limit);

-- name: GetOrderedEventTicket :one
SELECT user_id, expires_at, expires_at > now() AS active
FROM /* TEMPLATE: schema */event_stream_tickets
WHERE token_hash = sqlc.arg(token_hash);

-- name: CreateEventStreamTicket :exec
INSERT INTO /* TEMPLATE: schema */event_stream_tickets (token_hash, user_id, expires_at)
VALUES (sqlc.arg(token_hash), sqlc.arg(user_id), sqlc.arg(expires_at));

-- name: GetEventStreamTicketUser :one
SELECT user_id
FROM /* TEMPLATE: schema */event_stream_tickets
WHERE token_hash = sqlc.arg(token_hash)
  AND expires_at > now();

-- name: DeleteExpiredEventStreamTickets :execrows
DELETE FROM /* TEMPLATE: schema */event_stream_tickets
WHERE expires_at <= now();
