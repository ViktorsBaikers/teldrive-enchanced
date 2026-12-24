-- +goose Up

-- What Telegram answered for each channel when the bot was last added to it. The task that asked is
-- deleted after a day, and the owner needs the answer later: to see which channel is missing.
ALTER TABLE /* TEMPLATE: schema */bots ADD COLUMN provision_report jsonb;

-- +goose Down
ALTER TABLE /* TEMPLATE: schema */bots DROP COLUMN provision_report;
