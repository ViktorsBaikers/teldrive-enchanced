-- +goose Up

-- Two transitions join the receipt ledger: a claim whose request was not decided
-- gives its attempt back, and an administrator can open an exhausted budget again.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */preserve_lifecycle_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    v_released boolean;
    v_reopened boolean;
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'lifecycle evidence cannot be deleted';
    END IF;
    IF TG_TABLE_NAME IN ('request_admissions','import_destination_pins') THEN
        IF NEW IS DISTINCT FROM OLD THEN RAISE EXCEPTION 'immutable lifecycle identity'; END IF;
    ELSIF TG_TABLE_NAME = 'import_batches' THEN
        IF ROW(NEW.user_id,NEW.batch_id,NEW.origin_job_id,NEW.request_fingerprint,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.user_id,OLD.batch_id,OLD.origin_job_id,OLD.request_fingerprint,OLD.created_at)
            OR (OLD.dispatched AND ROW(NEW.dispatched,NEW.parent_id,NEW.destination_is_root,NEW.source_count)
                IS DISTINCT FROM ROW(OLD.dispatched,OLD.parent_id,OLD.destination_is_root,OLD.source_count))
            OR (OLD.terminal_failure_code IS NOT NULL AND NEW.terminal_failure_code IS DISTINCT FROM OLD.terminal_failure_code)
            OR (OLD.terminal_failure_code IS NOT NULL AND ROW(NEW.dispatched,NEW.parent_id,NEW.destination_is_root,NEW.source_count)
                IS DISTINCT FROM ROW(OLD.dispatched,OLD.parent_id,OLD.destination_is_root,OLD.source_count))
        THEN RAISE EXCEPTION 'immutable import admission'; END IF;
    ELSIF TG_TABLE_NAME = 'import_job_attempts' THEN
        IF ROW(NEW.attempt_id,NEW.user_id,NEW.batch_id,NEW.source_index,NEW.job_id,NEW.parent_id,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.attempt_id,OLD.user_id,OLD.batch_id,OLD.source_index,OLD.job_id,OLD.parent_id,OLD.created_at)
            OR (OLD.upload_id IS NOT NULL AND NEW.upload_id IS DISTINCT FROM OLD.upload_id)
            OR (OLD.selected_create IS NOT NULL AND NEW.selected_create IS DISTINCT FROM OLD.selected_create)
            OR (OLD.result_file_id IS NOT NULL AND NEW.result_file_id IS DISTINCT FROM OLD.result_file_id)
            OR (OLD.session_materialized AND NOT NEW.session_materialized)
            OR (OLD.terminal_failure_code IS NOT NULL AND NEW.terminal_failure_code IS DISTINCT FROM OLD.terminal_failure_code)
            OR (OLD.terminal_failure_code IS NOT NULL AND ROW(NEW.upload_id,NEW.selected_create,NEW.result_file_id,NEW.session_materialized)
                IS DISTINCT FROM ROW(OLD.upload_id,OLD.selected_create,OLD.result_file_id,OLD.session_materialized))
        THEN RAISE EXCEPTION 'immutable import attempt'; END IF;
    ELSIF TG_TABLE_NAME = 'channel_deletion_intents' THEN
        IF ROW(NEW.channel_id,NEW.intent_id,NEW.requested_by,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.channel_id,OLD.intent_id,OLD.requested_by,OLD.created_at)
            OR (OLD.state = 'deleted' AND NEW IS DISTINCT FROM OLD)
        THEN RAISE EXCEPTION 'immutable physical channel intent'; END IF;
    ELSE
        -- The claimed request never reached a decision, so its attempt is given back.
        v_released := OLD.state = 'deleting' AND NEW.state = 'cleanup_pending'
            AND NEW.attempts = OLD.attempts - 1;
        -- Only a budget that ended with a recorded refusal can be opened again.
        v_reopened := OLD.state = 'exhausted' AND OLD.cleanup_code = 'remote_delete_failed'
            AND NEW.state = 'cleanup_pending' AND NEW.attempts = 0;
        IF ROW(NEW.id,NEW.row_kind,NEW.user_id,NEW.channel_id,NEW.origin_kind,NEW.upload_id,NEW.part_no,NEW.lease_token,NEW.operation_id,NEW.destination_parent_id,NEW.destination_is_root,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.id,OLD.row_kind,OLD.user_id,OLD.channel_id,OLD.origin_kind,OLD.upload_id,OLD.part_no,OLD.lease_token,OLD.operation_id,OLD.destination_parent_id,OLD.destination_is_root,OLD.created_at)
            OR (OLD.message_id IS NOT NULL AND NEW.message_id IS DISTINCT FROM OLD.message_id)
            OR (OLD.result_file_id IS NOT NULL AND NEW.result_file_id IS DISTINCT FROM OLD.result_file_id)
            OR (OLD.job_id IS NOT NULL AND NEW.job_id IS DISTINCT FROM OLD.job_id)
            OR (NEW.attempts < OLD.attempts AND NOT v_released AND NOT v_reopened)
            OR NEW.attempts > OLD.attempts + 1
            OR (NEW.attempts > OLD.attempts AND (NEW.state <> 'deleting' OR OLD.row_kind <> 'message_attempt'))
            OR (OLD.terminal_at IS NOT NULL AND ROW(NEW.terminal_at,NEW.terminal_failure_code) IS DISTINCT FROM ROW(OLD.terminal_at,OLD.terminal_failure_code))
            OR (OLD.terminal_at IS NOT NULL AND NEW.lease_expires_at > OLD.lease_expires_at)
            OR (OLD.published_at IS NOT NULL AND NEW IS DISTINCT FROM OLD)
            OR (OLD.state IN ('deleted','exhausted') AND NEW.state IS DISTINCT FROM OLD.state AND NOT v_reopened)
            OR (OLD.state = 'bound' AND NEW.state NOT IN ('bound','cleanup_pending'))
            OR (OLD.state IN ('cleanup_pending','deleting','unresolved') AND NEW.state IN ('reserved','observed','bound'))
            OR (OLD.origin_part_created_at IS NOT NULL AND ROW(NEW.origin_part_created_at,NEW.origin_part_updated_at) IS DISTINCT FROM ROW(OLD.origin_part_created_at,OLD.origin_part_updated_at))
        THEN RAISE EXCEPTION 'nonmonotone remote receipt'; END IF;
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION /* TEMPLATE: schema */preserve_lifecycle_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'lifecycle evidence cannot be deleted';
    END IF;
    IF TG_TABLE_NAME IN ('request_admissions','import_destination_pins') THEN
        IF NEW IS DISTINCT FROM OLD THEN RAISE EXCEPTION 'immutable lifecycle identity'; END IF;
    ELSIF TG_TABLE_NAME = 'import_batches' THEN
        IF ROW(NEW.user_id,NEW.batch_id,NEW.origin_job_id,NEW.request_fingerprint,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.user_id,OLD.batch_id,OLD.origin_job_id,OLD.request_fingerprint,OLD.created_at)
            OR (OLD.dispatched AND ROW(NEW.dispatched,NEW.parent_id,NEW.destination_is_root,NEW.source_count)
                IS DISTINCT FROM ROW(OLD.dispatched,OLD.parent_id,OLD.destination_is_root,OLD.source_count))
            OR (OLD.terminal_failure_code IS NOT NULL AND NEW.terminal_failure_code IS DISTINCT FROM OLD.terminal_failure_code)
            OR (OLD.terminal_failure_code IS NOT NULL AND ROW(NEW.dispatched,NEW.parent_id,NEW.destination_is_root,NEW.source_count)
                IS DISTINCT FROM ROW(OLD.dispatched,OLD.parent_id,OLD.destination_is_root,OLD.source_count))
        THEN RAISE EXCEPTION 'immutable import admission'; END IF;
    ELSIF TG_TABLE_NAME = 'import_job_attempts' THEN
        IF ROW(NEW.attempt_id,NEW.user_id,NEW.batch_id,NEW.source_index,NEW.job_id,NEW.parent_id,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.attempt_id,OLD.user_id,OLD.batch_id,OLD.source_index,OLD.job_id,OLD.parent_id,OLD.created_at)
            OR (OLD.upload_id IS NOT NULL AND NEW.upload_id IS DISTINCT FROM OLD.upload_id)
            OR (OLD.selected_create IS NOT NULL AND NEW.selected_create IS DISTINCT FROM OLD.selected_create)
            OR (OLD.result_file_id IS NOT NULL AND NEW.result_file_id IS DISTINCT FROM OLD.result_file_id)
            OR (OLD.session_materialized AND NOT NEW.session_materialized)
            OR (OLD.terminal_failure_code IS NOT NULL AND NEW.terminal_failure_code IS DISTINCT FROM OLD.terminal_failure_code)
            OR (OLD.terminal_failure_code IS NOT NULL AND ROW(NEW.upload_id,NEW.selected_create,NEW.result_file_id,NEW.session_materialized)
                IS DISTINCT FROM ROW(OLD.upload_id,OLD.selected_create,OLD.result_file_id,OLD.session_materialized))
        THEN RAISE EXCEPTION 'immutable import attempt'; END IF;
    ELSIF TG_TABLE_NAME = 'channel_deletion_intents' THEN
        IF ROW(NEW.channel_id,NEW.intent_id,NEW.requested_by,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.channel_id,OLD.intent_id,OLD.requested_by,OLD.created_at)
            OR (OLD.state = 'deleted' AND NEW IS DISTINCT FROM OLD)
        THEN RAISE EXCEPTION 'immutable physical channel intent'; END IF;
    ELSE
        IF ROW(NEW.id,NEW.row_kind,NEW.user_id,NEW.channel_id,NEW.origin_kind,NEW.upload_id,NEW.part_no,NEW.lease_token,NEW.operation_id,NEW.destination_parent_id,NEW.destination_is_root,NEW.created_at)
            IS DISTINCT FROM ROW(OLD.id,OLD.row_kind,OLD.user_id,OLD.channel_id,OLD.origin_kind,OLD.upload_id,OLD.part_no,OLD.lease_token,OLD.operation_id,OLD.destination_parent_id,OLD.destination_is_root,OLD.created_at)
            OR (OLD.message_id IS NOT NULL AND NEW.message_id IS DISTINCT FROM OLD.message_id)
            OR (OLD.result_file_id IS NOT NULL AND NEW.result_file_id IS DISTINCT FROM OLD.result_file_id)
            OR (OLD.job_id IS NOT NULL AND NEW.job_id IS DISTINCT FROM OLD.job_id)
            OR NEW.attempts < OLD.attempts OR NEW.attempts > OLD.attempts + 1
            OR (NEW.attempts > OLD.attempts AND (NEW.state <> 'deleting' OR OLD.row_kind <> 'message_attempt'))
            OR (OLD.terminal_at IS NOT NULL AND ROW(NEW.terminal_at,NEW.terminal_failure_code) IS DISTINCT FROM ROW(OLD.terminal_at,OLD.terminal_failure_code))
            OR (OLD.terminal_at IS NOT NULL AND NEW.lease_expires_at > OLD.lease_expires_at)
            OR (OLD.published_at IS NOT NULL AND NEW IS DISTINCT FROM OLD)
            OR (OLD.state IN ('deleted','exhausted') AND NEW.state IS DISTINCT FROM OLD.state)
            OR (OLD.state = 'bound' AND NEW.state NOT IN ('bound','cleanup_pending'))
            OR (OLD.state IN ('cleanup_pending','deleting','unresolved') AND NEW.state IN ('reserved','observed','bound'))
            OR (OLD.origin_part_created_at IS NOT NULL AND ROW(NEW.origin_part_created_at,NEW.origin_part_updated_at) IS DISTINCT FROM ROW(OLD.origin_part_created_at,OLD.origin_part_updated_at))
        THEN RAISE EXCEPTION 'nonmonotone remote receipt'; END IF;
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd
