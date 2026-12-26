-- Only for a disposable test database. Never a migration.
CREATE SCHEMA b8_guard;
CREATE TABLE b8_guard.channel (
    one BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (one),
    name TEXT NOT NULL CHECK (name ~ '^teldrive-test-[0-9a-f]{8}$')
);
CREATE FUNCTION b8_guard.no_channel_deletion() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'test server: deleting a channel is not allowed' USING ERRCODE = 'B8001';
END $$;
-- The channel ID is unknown before the first sync, so the name admits it and the first row fixes the ID.
CREATE FUNCTION b8_guard.only_test_channel() RETURNS trigger LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('b8_guard.channel'));
    IF NEW.name IS DISTINCT FROM (SELECT name FROM b8_guard.channel)
       OR EXISTS (SELECT 1 FROM teldrive.channels WHERE channel_id <> NEW.channel_id) THEN
        RAISE EXCEPTION 'test server: only the test channel is allowed' USING ERRCODE = 'B8002';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER b8_no_channel_deletion BEFORE INSERT ON teldrive.channel_deletion_intents
    FOR EACH ROW EXECUTE FUNCTION b8_guard.no_channel_deletion();
CREATE TRIGGER b8_only_test_channel BEFORE INSERT OR UPDATE ON teldrive.channels
    FOR EACH ROW EXECUTE FUNCTION b8_guard.only_test_channel();
ALTER TABLE teldrive.channel_deletion_intents ENABLE ALWAYS TRIGGER b8_no_channel_deletion;
ALTER TABLE teldrive.channels ENABLE ALWAYS TRIGGER b8_only_test_channel;
