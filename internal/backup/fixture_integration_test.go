//go:build integration

package backup

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
)

// fillSQL puts invented rows into every table, with the values that are hard to carry in text: line
// breaks, tabs, backslashes, the end mark of COPY, empty strings beside NULL, dates beyond the
// calendar, and one value larger than a chunk of the copy.
const fillSQL = `
SET search_path = teldrive, public;
DO $$ DECLARE t regclass; BEGIN
 FOR t IN SELECT oid FROM pg_class WHERE relnamespace = 'teldrive'::regnamespace AND relkind = 'r' LOOP
  EXECUTE format('ALTER TABLE %s DISABLE TRIGGER USER', t);
 END LOOP;
END $$;
INSERT INTO users(user_id, display_name, username, role) VALUES
 (1, E'Line\nbreak\ttab\\ and \\. end', 'one', 'owner'), (2, '', NULL, 'user'), (3, E'\\.', E'\\N', 'admin');
INSERT INTO sessions(user_id, telegram_session, refresh_token_hash, expires_at) VALUES (1, '\x000a0d09ff5c2e', '\x01', 'infinity');
INSERT INTO api_keys(user_id, name, key_prefix, secret_hash, expires_at) VALUES (1, 'key', 'p', '\x02', '9999-12-31 23:59:59.999999+00');
INSERT INTO audit_events(user_id, action, resource_type, metadata) VALUES (2, 'a', 'r', '{"text": "a\nb\\", "n": 1.10}');
INSERT INTO bot_selection_counters(user_id, operation, next_value) VALUES (1, 'upload', 9);
INSERT INTO bots(bot_id, user_id, username, token_ciphertext, session, provision_report) VALUES (10, 1, 'bot', '\x00', NULL, '[]'), (11, 1, NULL, '\x', '\x', 'null');
INSERT INTO channel_deletion_intents(channel_id, intent_id, requested_by) VALUES (99, gen_random_uuid(), 1);
INSERT INTO channels(channel_id, user_id, name, selected, health) VALUES (100, 1, 'Канал 📼', true, 'healthy'), (101, 1, 'old', false, 'unknown');
INSERT INTO database_copy_settings(private_key_ciphertext, enabled, host, username, folder, host_key, password_ciphertext)
 VALUES ('\x01', true, 'nas', 'u', '/copies', 'ssh-ed25519 AAAA', '\x02');
INSERT INTO database_copy_runs(id, scheduled, state, finished_at, file_name, size_bytes, row_count) VALUES
 (gen_random_uuid(), true, 'running', NULL, 'b', NULL, NULL), (gen_random_uuid(), true, 'succeeded', now(), 'a', 1, 2);
INSERT INTO event_owner_incarnations(user_id) VALUES (1), (2), (3);
INSERT INTO event_owner_stream_state(owner_incarnation, high, floor) SELECT incarnation, 7, 2 FROM event_owner_incarnations WHERE user_id = 1;
UPDATE event_stream_allocator SET last_position = 7;
INSERT INTO event_stream_tickets(token_hash, user_id, expires_at) VALUES ('\x05', 1, now());
INSERT INTO files(id, user_id, parent_id, name, kind, size, mod_time, status, deleted_at) VALUES
 ('00000000-0000-0000-0000-00000000000b', 1, '00000000-0000-0000-0000-00000000000a', E'Film 2 \\ "a"\n.mkv', 'file', 5, '-infinity', 'active', NULL),
 ('00000000-0000-0000-0000-00000000000a', 1, NULL, 'Фильмы', 'folder', NULL, '0044-03-15 12:00:00+00 BC', 'active', NULL),
 ('00000000-0000-0000-0000-00000000000c', 1, '00000000-0000-0000-0000-00000000000a', 'gone.mkv', 'file', 0, now(), 'trashed', now());
INSERT INTO files(user_id, parent_id, name, kind, size, mod_time, hash_algorithm, hash_value)
 SELECT 1, '00000000-0000-0000-0000-00000000000a', 'Episode ' || i, 'file', i, now() + i * interval '1 microsecond', 'blake3', md5(i::text) FROM generate_series(1, 20000) i;
INSERT INTO file_parts(file_id, part_no, channel_id, message_id, plain_size, stored_size, salt, block_hashes, lost_at)
 SELECT id, 1, 100, row_number() OVER (ORDER BY id), size, size, '', decode(repeat(md5(name), 4), 'hex'), CASE WHEN size % 1000 = 0 THEN now() END FROM files WHERE kind = 'file';
INSERT INTO file_access_grants(file_id, owner_id, grantee_id, permission) VALUES ('00000000-0000-0000-0000-00000000000a', 1, 2, 'edit');
INSERT INTO file_bookmarks(user_id, file_id) VALUES (1, '00000000-0000-0000-0000-00000000000b');
INSERT INTO file_shares(id, file_id, owner_id, token_prefix, token_hash) VALUES ('00000000-0000-0000-0000-0000000000d1', '00000000-0000-0000-0000-00000000000b', 1, 'x', '\x07');
INSERT INTO share_download_sessions(token_hash, share_id, expires_at) VALUES ('\x08', '00000000-0000-0000-0000-0000000000d1', now());
INSERT INTO file_view_states(user_id, file_id, viewer_kind, position) VALUES (1, '00000000-0000-0000-0000-00000000000b', 'video', '{"seconds": 12.340}');
INSERT INTO upload_sessions(id, user_id, parent_id, name, expected_size, mod_time, part_size, state, expires_at) VALUES
 ('00000000-0000-0000-0000-0000000000e1', 1, '00000000-0000-0000-0000-00000000000a', 'open.mkv', -1, now(), 1, 'open', now());
INSERT INTO upload_parts(upload_id, part_no, channel_id, message_id, plain_size, stored_size, state) VALUES ('00000000-0000-0000-0000-0000000000e1', 1, 100, 900001, 1, 1, 'stored');
INSERT INTO upload_completion_receipts(upload_id, file_id, part_size, expires_at) VALUES (gen_random_uuid(), '00000000-0000-0000-0000-00000000000b', 1, now());
INSERT INTO request_admissions(id, user_id, request_kind, request_key, actor_user_id, request_fingerprint, upload_id) VALUES
 ('00000000-0000-0000-0000-0000000000f1', 1, 'upload', gen_random_uuid(), 1, sha256('a'), '00000000-0000-0000-0000-0000000000e1');
INSERT INTO guarded_upload_bindings(upload_id, user_id, request_admission_id, request_key, recovery_incarnation, name) VALUES
 ('00000000-0000-0000-0000-0000000000e1', 1, '00000000-0000-0000-0000-0000000000f1', gen_random_uuid(), gen_random_uuid(), 'n');
INSERT INTO guarded_upload_results(upload_id, user_id, request_admission_id, size, hash_algorithm, hash_value, file_id, generation, name, parent_segments) VALUES
 ('00000000-0000-0000-0000-0000000000e1', 1, '00000000-0000-0000-0000-0000000000f1', 1, 'blake3', repeat('0a', 32), gen_random_uuid(), 1, 'n', ARRAY['a,b', E'c"d\\', '', 'NULL', NULL]);
INSERT INTO idempotency_keys(user_id, scope, key, request_hash, expires_at) VALUES (1, 's', gen_random_uuid(), '\x09', now());
INSERT INTO import_batches(user_id, batch_id, origin_job_id, request_fingerprint) VALUES (1, '00000000-0000-0000-0000-0000000000b1', 5, sha256('b'));
INSERT INTO import_destination_pins(user_id, batch_id, destination_ordinal, anchor_is_root, spec_fingerprint, remainder_fingerprint, remainder_segments) VALUES
 (1, '00000000-0000-0000-0000-0000000000b1', -1, true, sha256('c'), sha256('d'), 0);
INSERT INTO import_job_attempts(attempt_id, user_id, batch_id, source_index, job_id) VALUES (gen_random_uuid(), 1, '00000000-0000-0000-0000-0000000000b1', 0, 6);
INSERT INTO remote_write_receipts(id, row_kind, user_id, channel_id, message_id, origin_kind, upload_id, part_no, lease_token, state, lease_expires_at) VALUES
 (gen_random_uuid(), 'message_attempt', 1, 100, 900001, 'upload', '00000000-0000-0000-0000-0000000000e1', 1, gen_random_uuid(), 'bound', now());
INSERT INTO telegram_login_flows(method, telegram_state_ciphertext, expires_at) VALUES ('qr', '\x0b', now());
INSERT INTO user_event_stream_state(user_id, last_event_id) VALUES (1, 3);
INSERT INTO user_events(user_id, event_type, resource_type, payload, owner_incarnation, strict_position) OVERRIDING SYSTEM VALUE
 SELECT 1, 'e', 'r', jsonb_build_object('text', repeat(E'0123456789\n', 500000)), incarnation, 1 FROM event_owner_incarnations WHERE user_id = 1;
INSERT INTO user_preferences(user_id, preferences) VALUES (1, '{"language": "ru"}');
INSERT INTO restore_hold(copied_at) VALUES ('2001-01-01Z');
INSERT INTO river_job(state, args, kind, metadata, errors, tags, unique_key, unique_states, finalized_at) VALUES
 ('completed', '{}', 'done', '{"user_id": 1}', ARRAY['{"error": "a\\b\"c"}'::jsonb, NULL], ARRAY['x', ''], '\x0c', B'10101010', now()),
 ('discarded', '{}', 'bad', '{}', NULL, '{}', NULL, NULL, now()),
 ('cancelled', '{}', 'off', '{}', NULL, '{}', NULL, NULL, now()),
 ('available', '{}', 'purge', '{}', NULL, '{}', NULL, NULL, NULL), ('running', '{}', 'purge', '{}', NULL, '{}', NULL, NULL, NULL),
 ('retryable', '{}', 'purge', '{}', NULL, '{}', NULL, NULL, NULL), ('scheduled', '{}', 'purge', '{}', NULL, '{}', NULL, NULL, NULL),
 ('pending', '{}', 'purge', '{}', NULL, '{}', NULL, NULL, NULL);
INSERT INTO river_job_dead_letter(state, args, kind, finalized_at) VALUES ('discarded', '{}', 'dead', now());
INSERT INTO river_job_sequence(key) VALUES ('k');
INSERT INTO river_job_sequence_inbox(key) VALUES ('k');
INSERT INTO river_leader(elected_at, expires_at, leader_id) VALUES (now(), now() + interval '1 day', 'l');
INSERT INTO river_notification(payload, topic) VALUES ('p', 't');
INSERT INTO river_periodic_job(id, next_run_at, kind, cron_expression) VALUES ('own', now(), 'k', '0 3 * * *');
INSERT INTO river_producer(client_id, queue_name, max_workers) VALUES ('c', 'q', 1);
INSERT INTO river_queue(name, paused_at, updated_at) VALUES ('paused', now(), now());
INSERT INTO river_workflow(id) VALUES ('w');
INSERT INTO river_workflow_attempt(workflow_id, attempt) VALUES ('w', 1);
INSERT INTO river_workflow_attempt_task(workflow_id, attempt, task, job_id, state) VALUES ('w', 1, 't', 1, 'completed');
INSERT INTO river_workflow_signal(workflow_id, attempt, key) VALUES ('w', 1, 'k');
INSERT INTO river_workflow_timer(workflow_id, next_fire_at) VALUES ('w', now());
INSERT INTO river_workflow_worklist(workflow_id, reason) VALUES ('w', 1);
DO $$ DECLARE t regclass; BEGIN
 FOR t IN SELECT oid FROM pg_class WHERE relnamespace = 'teldrive'::regnamespace AND relkind = 'r' LOOP
  EXECUTE format('ALTER TABLE %s ENABLE TRIGGER USER', t);
 END LOOP;
END $$;
RESET search_path;`

func fill(t *testing.T, ctx context.Context, conn *pgx.Conn) {
	t.Helper()
	if _, err := conn.Exec(ctx, fillSQL); err != nil {
		t.Fatal(err)
	}
	for _, table := range parseSchema(expectedSchema) {
		var filled bool
		if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM teldrive."+table.Name+")").Scan(&filled); err != nil || !filled {
			t.Fatalf("no row in table %s: %v", table.Name, err)
		}
	}
}

// tableRows digests every table without the code of the copy.
func tableRows(t *testing.T, ctx context.Context, conn *pgx.Conn) map[string]string {
	t.Helper()
	if _, err := conn.Exec(ctx, "SET timezone = 'UTC'"); err != nil {
		t.Fatal(err)
	}
	rows := map[string]string{}
	for _, table := range parseSchema(expectedSchema) {
		where := ""
		if table.Only != "" {
			where = " WHERE " + table.Only
		}
		var digest string
		if err := conn.QueryRow(ctx, `SELECT count(*) || ' ' || coalesce(md5(string_agg(md5(r::text), '' ORDER BY md5(r::text) COLLATE "C")), '')
FROM (SELECT * FROM teldrive.`+table.Name+where+") r").Scan(&digest); err != nil {
			t.Fatalf("read table %s: %v", table.Name, err)
		}
		rows[table.Name] = digest
	}
	return rows
}

// shape is everything of the schema that a restore takes away for a moment and has to bring back.
func shape(t *testing.T, ctx context.Context, conn *pgx.Conn) string {
	t.Helper()
	var text string
	if err := conn.QueryRow(ctx, `SELECT
 (SELECT string_agg(conrelid::regclass || conname || convalidated || pg_get_constraintdef(oid), E'\n' ORDER BY conrelid::regclass::text, conname) FROM pg_constraint WHERE connamespace = 'teldrive'::regnamespace)
 || (SELECT string_agg(tgrelid::regclass || tgname || tgenabled::text, E'\n' ORDER BY tgrelid::regclass::text, tgname) FROM pg_trigger WHERE NOT tgisinternal)`).Scan(&text); err != nil {
		t.Fatal(err)
	}
	return text
}
