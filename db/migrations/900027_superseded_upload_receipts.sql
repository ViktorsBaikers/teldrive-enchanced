-- +goose Up

-- A finished upload keeps the receipts of its superseded attempts, and nothing could clean
-- them: only an open, aborted or expired upload released its receipts. An attempt without
-- a stored part can no longer store one after the completion, so its receipt is eligible
-- too. Every message that a file part or an upload part names is still protected by
-- has_references.
CREATE OR REPLACE VIEW /* TEMPLATE: schema */lifecycle_receipt_status AS
SELECT r.id,
    COALESCE(
      (r.result_file_id IS NOT NULL AND EXISTS (
          SELECT 1 FROM /* TEMPLATE: schema */files f
          JOIN /* TEMPLATE: schema */file_parts fp ON fp.file_id = f.id
          WHERE f.id = r.result_file_id AND f.user_id = r.user_id AND f.status = 'deletion_pending'
            AND fp.channel_id = r.channel_id AND fp.message_id = r.message_id AND fp.part_no = r.part_no))
      OR (r.origin_kind = 'copy' AND op.published_at IS NULL
          AND (op.terminal_at IS NOT NULL OR op.lease_expires_at <= clock_timestamp()))
      OR (r.origin_kind = 'upload'
          AND us.terminal_failure_code IS DISTINCT FROM 'upload_destination_unknown'
          AND ((us.id IS NULL AND NOT EXISTS (
                SELECT 1 FROM /* TEMPLATE: schema */upload_completion_receipts c WHERE c.upload_id = r.upload_id))
            OR us.state IN ('aborted','expired')
            OR (r.state <> 'bound' AND r.result_file_id IS NULL AND r.lease_expires_at <= clock_timestamp()
                AND (us.state = 'completed' OR EXISTS (
                    SELECT 1 FROM /* TEMPLATE: schema */upload_completion_receipts c WHERE c.upload_id = r.upload_id)))
            OR (us.state <> 'completed' AND (
                us.terminal_failure_code IS NOT NULL OR us.expires_at <= clock_timestamp()
                OR up.state = 'failed'
                OR (up.lease_token IS DISTINCT FROM r.lease_token
                    AND r.lease_expires_at <= clock_timestamp())
                OR (up.lease_token = r.lease_token AND up.lease_expires_at <= clock_timestamp())
                OR (up.upload_id IS NULL AND r.lease_expires_at <= clock_timestamp()))))),
      FALSE) AS origin_eligible,
    (EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */file_parts fp
        JOIN /* TEMPLATE: schema */files f ON f.id = fp.file_id
        WHERE fp.channel_id = r.channel_id AND fp.message_id = r.message_id
          AND NOT (f.id IS NOT DISTINCT FROM r.result_file_id AND fp.part_no = r.part_no
                   AND f.user_id = r.user_id AND f.status = 'deletion_pending'))
     OR EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */upload_parts p
        JOIN /* TEMPLATE: schema */upload_sessions s ON s.id = p.upload_id
        WHERE p.channel_id = r.channel_id AND p.message_id = r.message_id
          AND NOT (r.origin_kind = 'upload' AND p.upload_id = r.upload_id
                   AND p.part_no = r.part_no AND s.user_id = r.user_id
                   AND s.state IN ('aborted','expired')
                   AND s.terminal_failure_code IS DISTINCT FROM 'upload_destination_unknown'))
    ) AS has_references
FROM /* TEMPLATE: schema */remote_write_receipts r
LEFT JOIN /* TEMPLATE: schema */remote_write_receipts op
    ON op.id = r.operation_id AND op.row_kind = 'copy_operation' AND op.user_id = r.user_id
LEFT JOIN /* TEMPLATE: schema */upload_sessions us
    ON us.id = r.upload_id AND us.user_id = r.user_id
LEFT JOIN /* TEMPLATE: schema */upload_parts up
    ON up.upload_id = r.upload_id AND up.part_no = r.part_no;

-- +goose Down
CREATE OR REPLACE VIEW /* TEMPLATE: schema */lifecycle_receipt_status AS
SELECT r.id,
    COALESCE(
      (r.result_file_id IS NOT NULL AND EXISTS (
          SELECT 1 FROM /* TEMPLATE: schema */files f
          JOIN /* TEMPLATE: schema */file_parts fp ON fp.file_id = f.id
          WHERE f.id = r.result_file_id AND f.user_id = r.user_id AND f.status = 'deletion_pending'
            AND fp.channel_id = r.channel_id AND fp.message_id = r.message_id AND fp.part_no = r.part_no))
      OR (r.origin_kind = 'copy' AND op.published_at IS NULL
          AND (op.terminal_at IS NOT NULL OR op.lease_expires_at <= clock_timestamp()))
      OR (r.origin_kind = 'upload'
          AND us.terminal_failure_code IS DISTINCT FROM 'upload_destination_unknown'
          AND ((us.id IS NULL AND NOT EXISTS (
                SELECT 1 FROM /* TEMPLATE: schema */upload_completion_receipts c WHERE c.upload_id = r.upload_id))
            OR us.state IN ('aborted','expired')
            OR (us.state <> 'completed' AND (
                us.terminal_failure_code IS NOT NULL OR us.expires_at <= clock_timestamp()
                OR up.state = 'failed'
                OR (up.lease_token IS DISTINCT FROM r.lease_token
                    AND r.lease_expires_at <= clock_timestamp())
                OR (up.lease_token = r.lease_token AND up.lease_expires_at <= clock_timestamp())
                OR (up.upload_id IS NULL AND r.lease_expires_at <= clock_timestamp()))))),
      FALSE) AS origin_eligible,
    (EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */file_parts fp
        JOIN /* TEMPLATE: schema */files f ON f.id = fp.file_id
        WHERE fp.channel_id = r.channel_id AND fp.message_id = r.message_id
          AND NOT (f.id IS NOT DISTINCT FROM r.result_file_id AND fp.part_no = r.part_no
                   AND f.user_id = r.user_id AND f.status = 'deletion_pending'))
     OR EXISTS (
        SELECT 1 FROM /* TEMPLATE: schema */upload_parts p
        JOIN /* TEMPLATE: schema */upload_sessions s ON s.id = p.upload_id
        WHERE p.channel_id = r.channel_id AND p.message_id = r.message_id
          AND NOT (r.origin_kind = 'upload' AND p.upload_id = r.upload_id
                   AND p.part_no = r.part_no AND s.user_id = r.user_id
                   AND s.state IN ('aborted','expired')
                   AND s.terminal_failure_code IS DISTINCT FROM 'upload_destination_unknown'))
    ) AS has_references
FROM /* TEMPLATE: schema */remote_write_receipts r
LEFT JOIN /* TEMPLATE: schema */remote_write_receipts op
    ON op.id = r.operation_id AND op.row_kind = 'copy_operation' AND op.user_id = r.user_id
LEFT JOIN /* TEMPLATE: schema */upload_sessions us
    ON us.id = r.upload_id AND us.user_id = r.user_id
LEFT JOIN /* TEMPLATE: schema */upload_parts up
    ON up.upload_id = r.upload_id AND up.part_no = r.part_no;
