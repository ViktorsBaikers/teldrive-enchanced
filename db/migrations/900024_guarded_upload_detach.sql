-- +goose Up

-- Every change of a finished guarded session was refused, also the detachment that
-- the foreign keys and the purge need. The purge of such a file or folder failed
-- for ever and took the other roots of its transaction with it.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */enforce_guarded_upload_completion() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    v_result bigint;
    v_detached record;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.guarded THEN
            RAISE EXCEPTION 'guarded upload evidence cannot be deleted';
        END IF;
        RETURN OLD;
    END IF;
    -- The purge of the published file or of its folder detaches a finished session.
    -- The binding and the result keep the admitted slot and the published file.
    IF OLD.guarded AND OLD.state IN ('completed','aborted','expired') THEN
        v_detached := OLD;
        IF NEW.file_id IS NULL THEN v_detached.file_id := NULL; END IF;
        IF NEW.parent_id IS NULL THEN v_detached.parent_id := NULL; END IF;
        v_detached.updated_at := NEW.updated_at;
        IF NEW IS NOT DISTINCT FROM v_detached THEN
            RETURN NEW;
        END IF;
    END IF;
    IF NEW.guarded AND NOT OLD.guarded THEN
        RAISE EXCEPTION 'guarded admission cannot be added after creation';
    END IF;
    IF OLD.guarded THEN
        IF NOT NEW.guarded THEN
            RAISE EXCEPTION 'guarded admission cannot be removed';
        END IF;
        IF NEW.parent_id IS DISTINCT FROM OLD.parent_id OR NEW.name IS DISTINCT FROM OLD.name THEN
            RAISE EXCEPTION 'guarded destination is immutable';
        END IF;
        IF OLD.guard_conflict_code IS NOT NULL
            AND NEW.guard_conflict_code IS DISTINCT FROM OLD.guard_conflict_code THEN
            RAISE EXCEPTION 'guarded conflict is sticky';
        END IF;
        IF OLD.state = 'completed' AND NEW IS DISTINCT FROM OLD THEN
            RAISE EXCEPTION 'completed guarded evidence is immutable';
        END IF;
        IF NEW.state = 'completed' AND OLD.state <> 'completed' THEN
            IF NEW.guard_conflict_code IS NOT NULL THEN
                RAISE EXCEPTION 'held guarded upload cannot complete';
            END IF;
            EXECUTE format(
                'SELECT count(*) FROM %I.guarded_upload_results r
                 JOIN %I.guarded_upload_bindings b ON b.upload_id=r.upload_id
                 WHERE r.upload_id=$1 AND r.user_id=$2 AND r.file_id=$3
                   AND b.parent_id IS NOT DISTINCT FROM r.parent_id
                   AND b.name=r.name AND b.mount_root IS NOT DISTINCT FROM r.mount_root',
                TG_TABLE_SCHEMA, TG_TABLE_SCHEMA
            ) INTO v_result USING NEW.id, NEW.user_id, NEW.file_id;
            IF v_result <> 1 THEN
                RAISE EXCEPTION 'guarded completion requires its comparison result';
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */enforce_guarded_upload_completion() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    v_result bigint;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.guarded THEN
            RAISE EXCEPTION 'guarded upload evidence cannot be deleted';
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.guarded AND NOT OLD.guarded THEN
        RAISE EXCEPTION 'guarded admission cannot be added after creation';
    END IF;
    IF OLD.guarded THEN
        IF NOT NEW.guarded THEN
            RAISE EXCEPTION 'guarded admission cannot be removed';
        END IF;
        IF NEW.parent_id IS DISTINCT FROM OLD.parent_id OR NEW.name IS DISTINCT FROM OLD.name THEN
            RAISE EXCEPTION 'guarded destination is immutable';
        END IF;
        IF OLD.guard_conflict_code IS NOT NULL
            AND NEW.guard_conflict_code IS DISTINCT FROM OLD.guard_conflict_code THEN
            RAISE EXCEPTION 'guarded conflict is sticky';
        END IF;
        IF OLD.state = 'completed' AND NEW IS DISTINCT FROM OLD THEN
            RAISE EXCEPTION 'completed guarded evidence is immutable';
        END IF;
        IF NEW.state = 'completed' AND OLD.state <> 'completed' THEN
            IF NEW.guard_conflict_code IS NOT NULL THEN
                RAISE EXCEPTION 'held guarded upload cannot complete';
            END IF;
            EXECUTE format(
                'SELECT count(*) FROM %I.guarded_upload_results r
                 JOIN %I.guarded_upload_bindings b ON b.upload_id=r.upload_id
                 WHERE r.upload_id=$1 AND r.user_id=$2 AND r.file_id=$3
                   AND b.parent_id IS NOT DISTINCT FROM r.parent_id
                   AND b.name=r.name AND b.mount_root IS NOT DISTINCT FROM r.mount_root',
                TG_TABLE_SCHEMA, TG_TABLE_SCHEMA
            ) INTO v_result USING NEW.id, NEW.user_id, NEW.file_id;
            IF v_result <> 1 THEN
                RAISE EXCEPTION 'guarded completion requires its comparison result';
            END IF;
        END IF;
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd
