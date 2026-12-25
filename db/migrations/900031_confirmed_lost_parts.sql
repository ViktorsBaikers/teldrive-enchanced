-- +goose Up

-- Whether Telegram missed the message of a lost part twice, at least an hour apart. Only such a part
-- puts its file on the list: a single answer has been wrong about messages that could be read again.
ALTER TABLE /* TEMPLATE: schema */file_parts ADD COLUMN lost_confirmed boolean NOT NULL DEFAULT false;

-- +goose Down
ALTER TABLE /* TEMPLATE: schema */file_parts DROP COLUMN lost_confirmed;
