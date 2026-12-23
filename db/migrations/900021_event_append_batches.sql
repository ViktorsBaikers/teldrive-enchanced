-- +goose Up

-- At rest this index is empty: every committed row of the ordered stream has a
-- position, and legacy rows have no incarnation. It lets the first deferred
-- trigger of a transaction find the rows that the transaction still has to place.
CREATE INDEX user_events_unpositioned_idx
    ON /* TEMPLATE: schema */user_events (id)
    WHERE strict_position IS NULL AND owner_incarnation IS NOT NULL;

-- The first deferred trigger places every row that the transaction has inserted,
-- in insertion order, with one allocator update and one update per stream state.
-- The triggers of the other rows find their position set and return. One update
-- of the same allocator and state row per event made the cost of a transaction
-- grow with the square of its events.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */append_user_event()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    v_pending boolean;
    v_rows bigint;
    v_assigned bigint;
    v_base bigint;
BEGIN
    IF NEW.owner_incarnation IS NULL THEN
        RETURN NULL;
    END IF;
    EXECUTE format(
        'SELECT strict_position IS NULL FROM %I.user_events WHERE id = $1',
        TG_TABLE_SCHEMA
    ) INTO v_pending USING NEW.id;
    IF v_pending IS NOT TRUE THEN
        RETURN NULL;
    END IF;
    EXECUTE format(
        'SELECT count(*) FROM %I.user_events
         WHERE strict_position IS NULL AND owner_incarnation IS NOT NULL',
        TG_TABLE_SCHEMA
    ) INTO v_rows;
    IF COALESCE(current_setting('teldrive.event_bulk', true), 'off') <> 'on' THEN
        v_assigned := COALESCE(NULLIF(current_setting('teldrive.events_assign_count', true), ''), '0')::bigint + v_rows;
        PERFORM set_config('teldrive.events_assign_count', v_assigned::text, true);
        IF v_assigned > 512 THEN
            RAISE EXCEPTION 'event append exceeds transaction bound' USING ERRCODE = '54000';
        END IF;
    END IF;
    PERFORM /* TEMPLATE: schema */hold_event_gate(TG_TABLE_SCHEMA);
    EXECUTE format(
        'SELECT last_position FROM %I.event_stream_allocator WHERE id = 1',
        TG_TABLE_SCHEMA
    ) INTO v_base;
    EXECUTE format(
        'WITH pending AS MATERIALIZED (
             SELECT id, row_number() OVER (ORDER BY id) AS place
             FROM %1$I.user_events
             WHERE strict_position IS NULL AND owner_incarnation IS NOT NULL
         ), placed AS (
             UPDATE %1$I.user_events AS event
             SET strict_position = $1 + pending.place
             FROM pending
             WHERE event.id = pending.id
             RETURNING event.id, event.user_id, event.owner_incarnation, event.strict_position
         ), allocated AS (
             UPDATE %1$I.event_stream_allocator
             SET last_position = last_position + (SELECT count(*) FROM placed)
             WHERE id = 1
         ), owners AS (
             INSERT INTO %1$I.event_owner_stream_state (owner_incarnation, high, floor)
             SELECT owner_incarnation, max(strict_position), 0 FROM placed GROUP BY owner_incarnation
             ON CONFLICT (owner_incarnation) DO UPDATE
             SET high = GREATEST(event_owner_stream_state.high, EXCLUDED.high),
                 updated_at = clock_timestamp()
         ), streams AS (
             INSERT INTO %1$I.user_event_stream_state (user_id, last_event_id, updated_at)
             SELECT user_id, max(id), now() FROM placed GROUP BY user_id
             ON CONFLICT (user_id) DO UPDATE
             SET last_event_id = GREATEST(user_event_stream_state.last_event_id, EXCLUDED.last_event_id),
                 updated_at = EXCLUDED.updated_at
         )
         SELECT pg_notify(''teldrive_events'', json_build_object(''user_id'', user_id)::text)
         FROM (SELECT DISTINCT user_id FROM placed) AS notified',
        TG_TABLE_SCHEMA
    ) USING v_base;
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

DROP FUNCTION /* TEMPLATE: schema */allocate_event_position(text);

-- +goose Down
-- +goose StatementBegin
CREATE FUNCTION /* TEMPLATE: schema */allocate_event_position(p_schema text)
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_position bigint;
BEGIN
    PERFORM /* TEMPLATE: schema */hold_event_gate(p_schema);
    EXECUTE format(
        'UPDATE %I.event_stream_allocator SET last_position = last_position + 1
         WHERE id = 1 RETURNING last_position',
        p_schema
    ) INTO v_position;
    RETURN v_position;
END;
$$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */append_user_event()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    v_position bigint;
    v_survived integer;
BEGIN
    IF NEW.owner_incarnation IS NULL THEN
        RETURN NULL;
    END IF;
    EXECUTE format(
        'SELECT 1 FROM %I.user_events WHERE id = $1',
        TG_TABLE_SCHEMA
    ) INTO v_survived USING NEW.id;
    IF v_survived IS NULL THEN
        RETURN NULL;
    END IF;
    IF COALESCE(current_setting('teldrive.event_bulk', true), 'off') <> 'on' THEN
        IF /* TEMPLATE: schema */event_bump_counter('teldrive.events_assign_count') > 512 THEN
            RAISE EXCEPTION 'event append exceeds transaction bound' USING ERRCODE = '54000';
        END IF;
    END IF;
    v_position := /* TEMPLATE: schema */allocate_event_position(TG_TABLE_SCHEMA);
    EXECUTE format(
        'UPDATE %I.user_events SET strict_position = $1 WHERE id = $2',
        TG_TABLE_SCHEMA
    ) USING v_position, NEW.id;
    EXECUTE format(
        'INSERT INTO %I.event_owner_stream_state (owner_incarnation, high, floor)
         VALUES ($1, $2, 0)
         ON CONFLICT (owner_incarnation) DO UPDATE
         SET high = GREATEST(event_owner_stream_state.high, EXCLUDED.high),
             updated_at = clock_timestamp()',
        TG_TABLE_SCHEMA
    ) USING NEW.owner_incarnation, v_position;
    EXECUTE format(
        'INSERT INTO %I.user_event_stream_state (user_id, last_event_id, updated_at)
         VALUES ($1, $2, now())
         ON CONFLICT (user_id) DO UPDATE
         SET last_event_id = GREATEST(user_event_stream_state.last_event_id, EXCLUDED.last_event_id),
             updated_at = EXCLUDED.updated_at',
        TG_TABLE_SCHEMA
    ) USING NEW.user_id, NEW.id;
    PERFORM pg_notify('teldrive_events', json_build_object('user_id', NEW.user_id)::text);
    RETURN NULL;
END;
$$;
-- +goose StatementEnd

DROP INDEX /* TEMPLATE: schema */user_events_unpositioned_idx;
