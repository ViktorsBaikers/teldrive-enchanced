-- +goose Up

-- The messages of a file in deletion_pending may already be deleted, so the state is
-- final. Upstream 2.0.19 restores and trashes by id after it has waited for the row
-- lock of a purge and would make such a file active again. No query of either server
-- changes the status of a file that it reads as deletion_pending.
-- +goose StatementBegin
CREATE FUNCTION /* TEMPLATE: schema */keep_deletion_pending() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'a file that is being deleted keeps its status';
END $$;
-- +goose StatementEnd
CREATE TRIGGER files_keep_deletion_pending
    BEFORE UPDATE ON /* TEMPLATE: schema */files
    FOR EACH ROW WHEN (OLD.status = 'deletion_pending' AND NEW.status <> 'deletion_pending')
    EXECUTE FUNCTION /* TEMPLATE: schema */keep_deletion_pending();

-- +goose Down
DROP TRIGGER files_keep_deletion_pending ON /* TEMPLATE: schema */files;
DROP FUNCTION /* TEMPLATE: schema */keep_deletion_pending();
