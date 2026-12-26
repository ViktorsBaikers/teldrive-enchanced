-- +goose Up

-- A 'legacy' receipt is written by the purge of a file whose parts were stored
-- without receipts. It has no upload and no copy operation, so the only clause of
-- lifecycle_receipt_status that can make it deletable is the exact part of a file
-- in deletion_pending. The table is empty when the schema comes from upstream.
ALTER TABLE /* TEMPLATE: schema */remote_write_receipts
    DROP CONSTRAINT remote_write_receipts_origin_kind_check,
    DROP CONSTRAINT remote_write_receipts_check3,
    ADD CONSTRAINT remote_write_receipts_origin_kind_check CHECK (origin_kind IN ('upload', 'copy', 'legacy')),
    ADD CONSTRAINT remote_write_receipts_check3 CHECK (
        (row_kind = 'copy_operation' AND origin_kind = 'copy' AND operation_id IS NOT NULL AND operation_id = id
         AND result_file_id IS NOT NULL AND upload_id IS NULL AND part_no IS NULL
         AND channel_id IS NULL AND message_id IS NULL AND attempts = 0
         AND destination_is_root IS NOT NULL
         AND destination_is_root = (destination_parent_id IS NULL)
         AND state IN ('reserved','bound','unresolved')
         AND origin_part_created_at IS NULL
         AND ((published_at IS NOT NULL) = (state = 'bound')))
        OR
        (row_kind = 'message_attempt' AND channel_id IS NOT NULL AND part_no IS NOT NULL
         AND destination_parent_id IS NULL AND destination_is_root IS NULL
         AND terminal_at IS NULL AND published_at IS NULL
         AND state IN ('reserved','observed','bound','cleanup_pending','deleting','deleted','exhausted','unresolved')
         AND (state IN ('reserved','unresolved') OR message_id IS NOT NULL)
         AND ((origin_kind = 'upload' AND upload_id IS NOT NULL AND operation_id IS NULL)
              OR (origin_kind = 'copy' AND upload_id IS NULL AND operation_id IS NOT NULL AND result_file_id IS NOT NULL)
              OR (origin_kind = 'legacy' AND upload_id IS NULL AND operation_id IS NULL AND result_file_id IS NOT NULL AND message_id IS NOT NULL)))
    );

-- +goose Down
LOCK TABLE /* TEMPLATE: schema */remote_write_receipts IN ACCESS EXCLUSIVE MODE;
-- +goose StatementBegin
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM /* TEMPLATE: schema */remote_write_receipts WHERE origin_kind = 'legacy') THEN
        RAISE EXCEPTION '900022_legacy_purge_receipts is forward-only while legacy receipts exist';
    END IF;
END $$;
-- +goose StatementEnd
ALTER TABLE /* TEMPLATE: schema */remote_write_receipts
    DROP CONSTRAINT remote_write_receipts_origin_kind_check,
    DROP CONSTRAINT remote_write_receipts_check3,
    ADD CONSTRAINT remote_write_receipts_origin_kind_check CHECK (origin_kind IN ('upload', 'copy')),
    ADD CONSTRAINT remote_write_receipts_check3 CHECK (
        (row_kind = 'copy_operation' AND origin_kind = 'copy' AND operation_id IS NOT NULL AND operation_id = id
         AND result_file_id IS NOT NULL AND upload_id IS NULL AND part_no IS NULL
         AND channel_id IS NULL AND message_id IS NULL AND attempts = 0
         AND destination_is_root IS NOT NULL
         AND destination_is_root = (destination_parent_id IS NULL)
         AND state IN ('reserved','bound','unresolved')
         AND origin_part_created_at IS NULL
         AND ((published_at IS NOT NULL) = (state = 'bound')))
        OR
        (row_kind = 'message_attempt' AND channel_id IS NOT NULL AND part_no IS NOT NULL
         AND destination_parent_id IS NULL AND destination_is_root IS NULL
         AND terminal_at IS NULL AND published_at IS NULL
         AND state IN ('reserved','observed','bound','cleanup_pending','deleting','deleted','exhausted','unresolved')
         AND (state IN ('reserved','unresolved') OR message_id IS NOT NULL)
         AND ((origin_kind = 'upload' AND upload_id IS NOT NULL AND operation_id IS NULL)
              OR (origin_kind = 'copy' AND upload_id IS NULL AND operation_id IS NOT NULL AND result_file_id IS NOT NULL)))
    );
