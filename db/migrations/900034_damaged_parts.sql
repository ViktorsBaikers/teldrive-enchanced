-- +goose Up

-- Where the content of a part begins to be damaged in Telegram: the offset in its plain content of an
-- encrypted block that does not decrypt. Such a part is also marked as lost, so that the lists and
-- their index need no second condition; that its message exists does not take the mark back.
ALTER TABLE /* TEMPLATE: schema */file_parts ADD COLUMN damaged_offset bigint;

-- +goose Down
ALTER TABLE /* TEMPLATE: schema */file_parts DROP COLUMN damaged_offset;
