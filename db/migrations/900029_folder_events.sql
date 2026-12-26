-- +goose Up

-- The event of a folder that goes to the trash, comes back or is deleted stands for everything
-- below it. An entry of its own keeps its event only where a client can still list it:
-- a trashed or deleted entry under a parent that the same change takes away has none, and a
-- restore names its root and the time of its deletion in teldrive.event_restored_root, so that
-- only entries which were in the trash before their folder are announced beside it.
-- A removed folder below another one has an event marked as covered: once its row is gone, nothing
-- else can name it to a client of the stream without mode=ordered. The ordered stream leaves it out.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */emit_file_event()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    row_value RECORD;
    event_name TEXT;
    location_value JSONB;
    restored TEXT;
    covered BOOLEAN;
BEGIN
    IF TG_OP = 'UPDATE' AND COALESCE(current_setting('teldrive.folder_size_rollup', true), 'off') = 'on' THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        IF /* TEMPLATE: schema */event_owner_is_retiring(TG_TABLE_SCHEMA, OLD.user_id) THEN
            RETURN NULL;
        END IF;
        covered := OLD.parent_id IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM /* TEMPLATE: schema */files AS parent
            WHERE parent.id = OLD.parent_id AND parent.status = 'active'
        );
        IF covered AND OLD.kind = 'file' THEN
            RETURN NULL;
        END IF;
        row_value := OLD;
        event_name := 'file.purged';
        location_value := jsonb_build_object(
            'old', jsonb_build_object('parentId', OLD.parent_id, 'name', OLD.name, 'kind', OLD.kind)
        );
        IF covered THEN
            location_value := location_value || jsonb_build_object('covered', true);
        END IF;
    ELSIF TG_OP = 'INSERT' THEN
        row_value := NEW;
        event_name := 'file.created';
        location_value := jsonb_build_object(
            'new', jsonb_build_object('parentId', NEW.parent_id, 'name', NEW.name, 'kind', NEW.kind)
        );
    ELSE
        row_value := NEW;
        IF ROW(
            OLD.parent_id, OLD.name, OLD.kind, OLD.mime_type, OLD.size,
            OLD.hash_algorithm, OLD.hash_value, OLD.encryption,
            OLD.encryption_key_version, OLD.status, OLD.mod_time, OLD.generation,
            OLD.deleted_at
        ) IS NOT DISTINCT FROM ROW(
            NEW.parent_id, NEW.name, NEW.kind, NEW.mime_type, NEW.size,
            NEW.hash_algorithm, NEW.hash_value, NEW.encryption,
            NEW.encryption_key_version, NEW.status, NEW.mod_time, NEW.generation,
            NEW.deleted_at
        ) THEN
            RETURN NEW;
        END IF;

        IF OLD.status IS DISTINCT FROM NEW.status THEN
            IF NEW.status = 'active' THEN
                restored := COALESCE(current_setting('teldrive.event_restored_root', true), '');
                IF restored <> '' AND NEW.id::text <> split_part(restored, '|', 1)
                   AND OLD.deleted_at::text = split_part(restored, '|', 2) THEN
                    RETURN NULL;
                END IF;
            ELSIF NEW.parent_id IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM /* TEMPLATE: schema */files AS parent
                WHERE parent.id = NEW.parent_id
                  AND (parent.status = 'active' OR parent.status = 'trashed' AND NEW.status = 'deletion_pending')
            ) THEN
                RETURN NULL;
            END IF;
        END IF;

        event_name := CASE
            WHEN OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'trashed' THEN 'file.trashed'
            WHEN OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'deletion_pending' THEN 'file.deletion_pending'
            WHEN OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'active' THEN 'file.restored'
            ELSE 'file.updated'
        END;
        location_value := jsonb_build_object(
            'old', jsonb_build_object('parentId', OLD.parent_id, 'name', OLD.name, 'kind', OLD.kind),
            'new', jsonb_build_object('parentId', NEW.parent_id, 'name', NEW.name, 'kind', NEW.kind)
        );
    END IF;

    EXECUTE format(
        'INSERT INTO %I.user_events (
             user_id, event_type, resource_type, resource_id, generation, payload, location
         ) VALUES ($1, $2, $3, $4, $5, $6, $7)',
        TG_TABLE_SCHEMA
    ) USING
        row_value.user_id,
        event_name,
        'file',
        row_value.id::text,
        row_value.generation,
        jsonb_strip_nulls(jsonb_build_object(
            'parentId', row_value.parent_id,
            'name', row_value.name,
            'kind', row_value.kind,
            'status', row_value.status
        )),
        location_value;

    RETURN NULL;
END;
$$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */emit_file_event()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    row_value RECORD;
    event_name TEXT;
    location_value JSONB;
BEGIN
    IF TG_OP = 'UPDATE' AND COALESCE(current_setting('teldrive.folder_size_rollup', true), 'off') = 'on' THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'DELETE' THEN
        IF /* TEMPLATE: schema */event_owner_is_retiring(TG_TABLE_SCHEMA, OLD.user_id) THEN
            RETURN NULL;
        END IF;
        row_value := OLD;
        event_name := 'file.purged';
        location_value := jsonb_build_object(
            'old', jsonb_build_object('parentId', OLD.parent_id, 'name', OLD.name, 'kind', OLD.kind)
        );
    ELSIF TG_OP = 'INSERT' THEN
        row_value := NEW;
        event_name := 'file.created';
        location_value := jsonb_build_object(
            'new', jsonb_build_object('parentId', NEW.parent_id, 'name', NEW.name, 'kind', NEW.kind)
        );
    ELSE
        row_value := NEW;
        IF ROW(
            OLD.parent_id, OLD.name, OLD.kind, OLD.mime_type, OLD.size,
            OLD.hash_algorithm, OLD.hash_value, OLD.encryption,
            OLD.encryption_key_version, OLD.status, OLD.mod_time, OLD.generation,
            OLD.deleted_at
        ) IS NOT DISTINCT FROM ROW(
            NEW.parent_id, NEW.name, NEW.kind, NEW.mime_type, NEW.size,
            NEW.hash_algorithm, NEW.hash_value, NEW.encryption,
            NEW.encryption_key_version, NEW.status, NEW.mod_time, NEW.generation,
            NEW.deleted_at
        ) THEN
            RETURN NEW;
        END IF;

        event_name := CASE
            WHEN OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'trashed' THEN 'file.trashed'
            WHEN OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'deletion_pending' THEN 'file.deletion_pending'
            WHEN OLD.status IS DISTINCT FROM NEW.status AND NEW.status = 'active' THEN 'file.restored'
            ELSE 'file.updated'
        END;
        location_value := jsonb_build_object(
            'old', jsonb_build_object('parentId', OLD.parent_id, 'name', OLD.name, 'kind', OLD.kind),
            'new', jsonb_build_object('parentId', NEW.parent_id, 'name', NEW.name, 'kind', NEW.kind)
        );
    END IF;

    EXECUTE format(
        'INSERT INTO %I.user_events (
             user_id, event_type, resource_type, resource_id, generation, payload, location
         ) VALUES ($1, $2, $3, $4, $5, $6, $7)',
        TG_TABLE_SCHEMA
    ) USING
        row_value.user_id,
        event_name,
        'file',
        row_value.id::text,
        row_value.generation,
        jsonb_strip_nulls(jsonb_build_object(
            'parentId', row_value.parent_id,
            'name', row_value.name,
            'kind', row_value.kind,
            'status', row_value.status
        )),
        location_value;

    RETURN NULL;
END;
$$;
-- +goose StatementEnd
