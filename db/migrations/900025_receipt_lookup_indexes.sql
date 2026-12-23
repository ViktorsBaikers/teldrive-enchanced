-- +goose Up

-- Every publication and hierarchy change looks receipts and admissions up by these
-- columns. Both tables keep one row for each part and request for ever.
CREATE INDEX remote_write_receipts_result_file_idx
    ON /* TEMPLATE: schema */remote_write_receipts (result_file_id)
    WHERE result_file_id IS NOT NULL;

CREATE INDEX remote_write_receipts_destination_parent_idx
    ON /* TEMPLATE: schema */remote_write_receipts (destination_parent_id)
    WHERE row_kind = 'copy_operation' AND destination_parent_id IS NOT NULL;

CREATE INDEX remote_write_receipts_job_idx
    ON /* TEMPLATE: schema */remote_write_receipts (job_id)
    WHERE job_id IS NOT NULL;

CREATE INDEX remote_write_receipts_wakeup_job_idx
    ON /* TEMPLATE: schema */remote_write_receipts (wakeup_job_id)
    WHERE wakeup_job_id IS NOT NULL;

CREATE INDEX request_admissions_upload_idx
    ON /* TEMPLATE: schema */request_admissions (upload_id)
    WHERE upload_id IS NOT NULL;

CREATE INDEX request_admissions_copy_operation_idx
    ON /* TEMPLATE: schema */request_admissions (copy_operation_id)
    WHERE copy_operation_id IS NOT NULL;

-- +goose Down
DROP INDEX /* TEMPLATE: schema */request_admissions_copy_operation_idx;
DROP INDEX /* TEMPLATE: schema */request_admissions_upload_idx;
DROP INDEX /* TEMPLATE: schema */remote_write_receipts_wakeup_job_idx;
DROP INDEX /* TEMPLATE: schema */remote_write_receipts_job_idx;
DROP INDEX /* TEMPLATE: schema */remote_write_receipts_destination_parent_idx;
DROP INDEX /* TEMPLATE: schema */remote_write_receipts_result_file_idx;
