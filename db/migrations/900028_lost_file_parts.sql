-- +goose Up

-- When the message of a part was found missing in Telegram. The mark leaves with the row, so a
-- replaced or deleted file needs no cleaning up.
ALTER TABLE /* TEMPLATE: schema */file_parts ADD COLUMN lost_at timestamptz;

CREATE INDEX file_parts_lost_idx
    ON /* TEMPLATE: schema */file_parts (file_id)
    WHERE lost_at IS NOT NULL;

-- Without statistics the planner expects thousands of marks and sorts all files instead.
ANALYZE /* TEMPLATE: schema */file_parts (lost_at);

-- +goose Down
DROP INDEX /* TEMPLATE: schema */file_parts_lost_idx;

ALTER TABLE /* TEMPLATE: schema */file_parts DROP COLUMN lost_at;
