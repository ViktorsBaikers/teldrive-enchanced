//go:build integration

package backup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/ssh"

	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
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
INSERT INTO database_copy_settings(private_key_ciphertext, enabled, host, username, folder, host_key, tested_at, password_ciphertext)
 VALUES ('\x01', true, 'nas', 'u', '/copies', 'ssh-ed25519 AAAA', now(), '\x02');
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
INSERT INTO file_parts(file_id, part_no, channel_id, message_id, plain_size, stored_size, salt, block_hashes, lost_at, damaged_offset)
 SELECT id, 1, 100, row_number() OVER (ORDER BY id), size, size, '', decode(repeat(md5(name), 4), 'hex'), CASE WHEN size % 1000 = 0 THEN now() END, CASE WHEN size % 2000 = 0 THEN 65536 END FROM files WHERE kind = 'file';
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

func connect(t *testing.T, url string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func acceptKeys(Keys) error { return nil }

func testExport(t *testing.T, conn *pgx.Conn) ([]byte, Manifest, error) {
	t.Helper()
	var file bytes.Buffer
	manifest, err := export(t.Context(), conn, "teldrive", "test", testKeys, cheapRecipient(t), &file)
	return file.Bytes(), manifest, err
}

// checkRoundTrip needs a filled and an empty database.
func checkRoundTrip(t *testing.T, source, target string) {
	ctx := t.Context()
	from := connect(t, source)
	file, manifest, err := testExport(t, from)
	if err != nil {
		t.Fatal(err)
	}
	want, wantShape := tableRows(t, ctx, from), shape(t, ctx, from)
	var keys Keys
	restored, err := Restore(ctx, database.Config{URL: target}, bytes.NewReader(file), testPassword, func(k Keys) error { keys = k; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if keys.DataKey != testKeys.DataKey || len(restored.Unknown) != 0 || restored.Manifest.Rows() != manifest.Rows() {
		t.Fatalf("restored: %v, %d of %d rows", restored.Unknown, restored.Manifest.Rows(), manifest.Rows())
	}
	to := connect(t, target)
	got := tableRows(t, ctx, to)
	var changed []string
	for name := range maps.Keys(want) {
		if got[name] != want[name] {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	if separated := []string{"database_copy_runs", "database_copy_settings", "event_stream_allocator", "recovery_incarnations", "restore_hold"}; !slices.Equal(changed, separated) {
		t.Fatalf("tables that differ: %v, want only %v", changed, separated)
	}
	if shape(t, ctx, to) != wantShape {
		t.Error("constraints or triggers differ after the restore")
	}
	for _, sequence := range manifest.Sequences {
		var next, last int64
		if err := errors.Join(
			from.QueryRow(ctx, "SELECT last_value FROM teldrive."+sequence.Name).Scan(&last),
			to.QueryRow(ctx, "SELECT nextval($1::text::regclass)", "teldrive."+sequence.Name).Scan(&next)); err != nil || next < last || sequence.IsCalled && next != last+1 {
			t.Errorf("sequence %s: next value %d after %d, %v", sequence.Name, next, last, err)
		}
	}
	var enabled bool
	var sourceID, fileID string
	if err := errors.Join(
		from.QueryRow(ctx, "SELECT file_id FROM teldrive.database_copy_settings").Scan(&sourceID),
		to.QueryRow(ctx, "SELECT enabled, file_id FROM teldrive.database_copy_settings").Scan(&enabled, &fileID)); err != nil || enabled || fileID == sourceID {
		t.Errorf("copies of the restored database: enabled %v, same names %v, %v", enabled, fileID == sourceID, err)
	}
	var waiting int
	if err := to.QueryRow(ctx, "SELECT count(*) FROM teldrive.river_job WHERE finalized_at IS NULL").Scan(&waiting); err != nil || waiting != 0 {
		t.Errorf("%d jobs would start, %v", waiting, err)
	}
	pool, err := pgxpool.New(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	hold, err := WorkersHeld(ctx, pool)
	if err != nil || hold == nil || !hold.CopiedAt.Equal(restored.Header.CreatedAt.Truncate(time.Microsecond)) {
		t.Fatalf("hold = %+v, %v", hold, err)
	}
	// The version before the last migration knows the hold too, the one before that does not.
	if err := database.Rollback(ctx, database.Config{URL: target}); err != nil {
		t.Fatalf("roll back the last migration: %v", err)
	}
	if err := database.Rollback(ctx, database.Config{URL: target}); err == nil || !strings.Contains(err.Error(), "resume-workers") {
		t.Errorf("roll back a held database: %v", err)
	}
	if hold, err = ReleaseWorkers(ctx, pool); err != nil || hold == nil {
		t.Fatalf("release: %+v, %v", hold, err)
	}
	if hold, err = WorkersHeld(ctx, pool); err != nil || hold != nil {
		t.Fatalf("hold after release = %+v, %v", hold, err)
	}
}

// checkRefusals needs a filled and an empty database, and leaves the second one empty.
func checkRefusals(t *testing.T, source, target string) {
	ctx := t.Context()
	from := connect(t, source)
	file, _, err := testExport(t, from)
	if err != nil {
		t.Fatal(err)
	}
	restore := func(url string, file []byte, password string, keys func(Keys) error) error {
		_, err := Restore(ctx, database.Config{URL: url}, bytes.NewReader(file), password, keys)
		return err
	}
	before := tableRows(t, ctx, from)
	if err := restore(source, file, testPassword, acceptKeys); !errors.Is(err, ErrNotEmpty) {
		t.Errorf("filled database: %v", err)
	}
	if !maps.Equal(tableRows(t, ctx, from), before) {
		t.Error("the refused restore changed the filled database")
	}
	refused := errors.New("no")
	for name, attempt := range map[string]struct {
		file     []byte
		password string
		keys     func(Keys) error
		want     error
	}{
		"wrong password": {file, "wrong", acceptKeys, ErrPassword},
		"cut file":       {file[:len(file)-1], testPassword, acceptKeys, ErrDamaged},
		"keys refused":   {file, testPassword, func(Keys) error { return refused }, refused},
	} {
		if err := restore(target, attempt.file, attempt.password, attempt.keys); !errors.Is(err, attempt.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	other := connect(t, target)
	if err := restore(target, file, testPassword, acceptKeys); !errors.Is(err, ErrInUse) {
		t.Errorf("another connection: %v", err)
	}
	for create, drop := range map[string]string{
		"CREATE TABLE public.own (a int)":                       "DROP TABLE public.own",
		"CREATE SCHEMA own; CREATE VIEW own.v AS SELECT 1 AS a": "DROP SCHEMA own CASCADE",
		"CREATE TYPE public.own AS ENUM ('a')":                  "DROP TYPE public.own",
		"SELECT lo_create(4242)":                                "SELECT lo_unlink(4242)",
	} {
		if _, err := other.Exec(ctx, create); err != nil {
			t.Fatal(err)
		}
		if err := restore(target, file, testPassword, acceptKeys); !errors.Is(err, ErrNotEmpty) {
			t.Errorf("after %s: %v", create, err)
		}
		if _, err := other.Exec(ctx, drop); err != nil {
			t.Fatal(err)
		}
	}
	if err := checkEmpty(ctx, other); err != nil {
		t.Errorf("refused restores left something: %v", err)
	}
}

// checkStopped needs a filled and an empty database. A restore that is cancelled while it writes
// leaves no rows, and workers stay off.
func checkStopped(t *testing.T, source, target string) {
	file, _, err := testExport(t, connect(t, source))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err = Restore(ctx, database.Config{URL: target}, &cancelOnSecondRead{Reader: bytes.NewReader(file), cancel: cancel, after: len(file) / 2}, testPassword, acceptKeys)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	conn := connect(t, target)
	var users, holds int
	if err := conn.QueryRow(t.Context(), "SELECT (SELECT count(*) FROM teldrive.users), (SELECT count(*) FROM teldrive.restore_hold)").Scan(&users, &holds); err != nil || users != 0 || holds != 1 {
		t.Fatalf("%d users, %d holds, %v", users, holds, err)
	}
}

type cancelOnSecondRead struct {
	*bytes.Reader
	cancel context.CancelFunc
	after  int
	second bool
}

func (r *cancelOnSecondRead) Seek(offset int64, whence int) (int64, error) {
	r.second = true
	return r.Reader.Seek(offset, whence)
}

func (r *cancelOnSecondRead) Read(p []byte) (int, error) {
	if r.second && r.Reader.Len() < r.after {
		r.cancel()
	}
	return r.Reader.Read(p)
}

// checkUnusualSource needs a filled database and changes it.
func checkUnusualSource(t *testing.T, source, target string) {
	ctx := t.Context()
	from := connect(t, source)
	change := func(sql string) {
		t.Helper()
		if _, err := from.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	change("INSERT INTO teldrive.migrations(version_id, is_applied) VALUES (999999, true)")
	if _, _, err := testExport(t, from); !errors.Is(err, ErrMigrations) {
		t.Errorf("unknown migration: %v", err)
	}
	change("DELETE FROM teldrive.migrations WHERE version_id = 999999; ALTER TABLE teldrive.users ADD COLUMN own int")
	if _, _, err := testExport(t, from); !errors.Is(err, ErrSchema) {
		t.Errorf("additional column: %v", err)
	}
	change("ALTER TABLE teldrive.users DROP COLUMN own; CREATE TABLE teldrive.own (a text); INSERT INTO teldrive.own VALUES ('x')")
	file, manifest, err := testExport(t, from)
	if err != nil || manifest.Tables["own"].Rows != 1 {
		t.Fatalf("additional table: %+v %v", manifest.Tables["own"], err)
	}
	restored, err := Restore(ctx, database.Config{URL: target}, bytes.NewReader(file), testPassword, acceptKeys)
	if err != nil || !slices.Equal(restored.Unknown, []string{"own"}) {
		t.Fatalf("restore with an additional table: %v %v", restored.Unknown, err)
	}
	change("DROP TABLE teldrive.own")
}

// checkService needs a filled database. It sets the copy up, makes one, and lets one fail.
func checkService(t *testing.T, source string) {
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "DELETE FROM teldrive.database_copy_settings; DELETE FROM teldrive.database_copy_runs"); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(make([]byte, 32), rand.NewChaCha8([32]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	var log bytes.Buffer
	service, err := NewService(pool, cipher, "teldrive", "test", testKeys, slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close(context.Background())
	service.recipient = func(password string) (age.Recipient, error) {
		if password != testPassword {
			t.Errorf("another password is used")
		}
		return cheapRecipient(t), nil
	}
	status, err := service.Status(ctx)
	if err != nil || status.Settings.Enabled || status.LastGood != nil || !strings.HasPrefix(status.Settings.PublicKey, "ssh-ed25519 ") {
		t.Fatalf("first status: %+v %v", status, err)
	}
	if _, err := service.Start(ctx); !errors.Is(err, ErrNotConfigured) {
		t.Fatalf("start without settings: %v", err)
	}
	server, to := startServer(t, &testServer{})
	key, err := service.load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	private, err := service.privateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(private)
	if err != nil {
		t.Fatal(err)
	}
	server.allow(signer.PublicKey())
	password := testPassword
	input := SettingsInput{Host: to.host, Port: to.port, Username: "copy", Folder: server.dir, MinuteOfDay: 200, Password: &password}
	if _, err := service.Save(ctx, input); err != nil {
		t.Fatal(err)
	}
	input.Enabled, input.Password = true, nil
	if _, err := service.Save(ctx, input); !errors.Is(err, ErrNotTested) {
		t.Fatalf("turn on before a test: %v", err)
	}
	seen, err := service.Test(ctx, "")
	if err != nil || seen.Trusted || !strings.Contains(seen.HostKeyFingerprint, "SHA256:") {
		t.Fatalf("test: %+v %v", seen, err)
	}
	if _, err := service.Save(ctx, input); !errors.Is(err, ErrNotTested) {
		t.Fatalf("turn on before the host key is trusted: %v", err)
	}
	if _, err := service.Start(ctx); !errors.Is(err, ErrHostKeyUnknown) {
		t.Fatalf("start before the host key is trusted: %v", err)
	}
	if result, err := service.Test(ctx, "ssh-ed25519 SHA256:other"); !errors.Is(err, ErrHostKeyChanged) || result.HostKeyFingerprint != seen.HostKeyFingerprint {
		t.Fatalf("trust another host key: %+v %v", result, err)
	}
	if tested, err := service.Test(ctx, seen.HostKeyFingerprint); err != nil || !tested.Trusted {
		t.Fatalf("trust the host key: %+v %v", tested, err)
	}
	folder := input.Folder
	input.Folder = folder + "/other"
	if _, err := service.Save(ctx, input); !errors.Is(err, ErrNotTested) {
		t.Fatalf("turn on with another folder: %v", err)
	}
	input.Folder = folder
	settings, err := service.Save(ctx, input)
	if err != nil || !settings.Enabled || !settings.PasswordSet || settings.HostKeyFingerprint != seen.HostKeyFingerprint || settings.TestedAt == nil {
		t.Fatalf("turn on: %+v %v", settings, err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO teldrive.database_copy_runs(id, scheduled, file_name) VALUES (gen_random_uuid(), true, 'left by a crash')"); err != nil {
		t.Fatal(err)
	}
	if status, err := service.Status(ctx); err != nil || status.Runs[0].State != "failed" || status.Runs[0].ErrorCode != "interrupted" {
		t.Fatalf("run of a process that ended: %+v %v", status.Runs, err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM teldrive.database_copy_runs"); err != nil {
		t.Fatal(err)
	}
	// Nothing that was ever copied: the schedule starts at once, and only once.
	if err := service.startIfDue(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Start(ctx); !errors.Is(err, ErrRunning) {
		t.Errorf("second start: %v", err)
	}
	if _, err := service.Test(ctx, ""); !errors.Is(err, ErrRunning) {
		t.Errorf("test during a copy: %v", err)
	}
	if err := service.Write(ctx, io.Discard); !errors.Is(err, ErrRunning) {
		t.Errorf("download during a copy: %v", err)
	}
	run := waitForRun(t, service)
	if run.State != "succeeded" || !run.Scheduled || run.SizeBytes == nil || *run.Rows < 40000 {
		t.Fatalf("run = %+v", run)
	}
	if err := service.startIfDue(ctx); err != nil {
		t.Fatal(err)
	}
	if status, err = service.Status(ctx); err != nil || len(status.Runs) != 1 || status.LastGood == nil || status.LastGood.ID != run.ID {
		t.Fatalf("status = %+v %v", status, err)
	}
	stored, err := os.ReadFile(filepath.Join(server.dir, run.FileName))
	if err != nil || int64(len(stored)) != *run.SizeBytes {
		t.Fatalf("stored %d bytes: %v", len(stored), err)
	}
	if _, manifest, err := Verify(bytes.NewReader(stored), testPassword); err != nil || manifest.Rows() != *run.Rows {
		t.Fatalf("verify: %d rows, %v", manifest.Rows(), err)
	}
	var download bytes.Buffer
	if err := service.Write(ctx, &download); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Verify(&download, testPassword); err != nil {
		t.Fatalf("download: %v", err)
	}
	if err := service.Write(ctx, &fullDisk{100000}); !errors.Is(err, errFull) {
		t.Fatalf("download that stops: %v", err)
	}
	waitForLock(t, service)
	// The end of a copy that nobody could record: the next look at the runs marks it.
	if _, err := pool.Exec(ctx, `CREATE FUNCTION teldrive.refuse_end() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the database is away'; END $$;
CREATE TRIGGER refuse_end BEFORE UPDATE ON teldrive.database_copy_runs FOR EACH ROW WHEN (NEW.state = 'succeeded') EXECUTE FUNCTION teldrive.refuse_end();`); err != nil {
		t.Fatal(err)
	}
	server.put(t, run.FileName+tempSuffix)
	time.Sleep(time.Second) // the name of a copy has its second
	unrecorded, err := service.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	service.runs.Wait()
	if status, err := service.Status(ctx); err != nil || status.Runs[0].ID != unrecorded.ID || status.Runs[0].State != "failed" || status.Runs[0].ErrorCode != "interrupted" {
		t.Fatalf("run without a recorded end: %+v %v", status.Runs, err)
	}
	if names := server.names(t); !slices.Equal(names, []string{run.FileName, unrecorded.FileName}) {
		t.Fatalf("files after a cut copy and a new one: %v", names)
	}
	if _, err := pool.Exec(ctx, "DROP TRIGGER refuse_end ON teldrive.database_copy_runs; DROP FUNCTION teldrive.refuse_end()"); err != nil {
		t.Fatal(err)
	}
	// A run that a wrong clock dated hides neither the newer ones nor a missing copy.
	if _, err := pool.Exec(ctx, `INSERT INTO teldrive.database_copy_runs(id, scheduled, file_name, state, started_at, finished_at)
VALUES (gen_random_uuid(), true, 'from the future', 'succeeded', now() + interval '3 years', now() + interval '3 years')`); err != nil {
		t.Fatal(err)
	}
	if status, err := service.Status(ctx); err != nil || status.Runs[0].ID != unrecorded.ID || status.LastGood.ID != run.ID {
		t.Fatalf("status with a run in the future: %+v %v", status, err)
	}
	other, _ := startServer(t, &testServer{})
	if _, err := pool.Exec(ctx, "UPDATE teldrive.database_copy_settings SET port = $1", other.port); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if run := waitForRun(t, service); run.State != "failed" || run.ErrorCode != "host_key_changed" {
		t.Fatalf("run with another host key = %+v", run)
	}
	if health, err := service.Health(ctx); err != nil || !health.Enabled || health.Last.ErrorCode != "host_key_changed" || health.LastGood.ID != run.ID || health.Hold == nil {
		t.Fatalf("health = %+v %v", health, err)
	}
	if _, err := ReleaseWorkers(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if health, err := service.Health(ctx); err != nil || health.Hold != nil {
		t.Fatalf("health after the release = %+v %v", health, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE teldrive.database_copy_runs SET state = 'failed', error_code = 'failed' WHERE started_at < now()"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "UPDATE teldrive.database_copy_runs SET started_at = started_at - interval '2 hours' WHERE started_at < now()"); err != nil {
		t.Fatal(err)
	}
	if err := service.startIfDue(ctx); err != nil {
		t.Fatal(err)
	}
	if run := waitForRun(t, service); !run.Scheduled || run.ErrorCode != "host_key_changed" || run.FileName == "from the future" {
		t.Fatalf("daily copy with only a future good one = %+v", run)
	}
	input.Port, input.Enabled = other.port, false
	if _, err := pool.Exec(ctx, "UPDATE teldrive.database_copy_settings SET port = $1", to.port); err != nil {
		t.Fatal(err)
	}
	if settings, err := service.Save(ctx, input); err != nil || settings.HostKeyFingerprint != "" || settings.TestedAt != nil {
		t.Fatalf("another port keeps the host key: %+v %v", settings, err)
	}
	if err := service.ForgetHostKey(ctx); err != nil {
		t.Fatal(err)
	}
	var told []string
	for line := range strings.Lines(log.String()) {
		if line = strings.TrimSpace(line); !strings.Contains(line, "database_copy.failed") && !strings.Contains(line, "database_copy.succeeded") {
			told = append(told, strings.TrimPrefix(line, "level=INFO msg=database_copy."))
		}
	}
	if want := []string{
		"target_changed", "password_changed", "host_key_trusted", "turned_on", "downloaded complete=true", "downloaded complete=false",
		`level=ERROR msg=database_copy.result_not_recorded error="ERROR: the database is away (SQLSTATE P0001)"`,
		"target_changed", "turned_off", "host_key_forgotten",
	}; !slices.Equal(told, want) {
		t.Fatalf("log:\n%s", strings.Join(told, "\n"))
	}
	var secrets int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM teldrive.database_copy_settings s, teldrive.database_copy_runs r
WHERE s::text || r::text LIKE '%' || $1 || '%'`, testPassword).Scan(&secrets); err != nil || secrets != 0 {
		t.Fatalf("the password is readable in %d rows, %v", secrets, err)
	}
}

// waitForLock waits for the end of a download that stopped: the database frees the lock of a closed
// connection a moment later.
func waitForLock(t *testing.T, service *Service) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		_, unlock, err := service.lock(t.Context())
		if err == nil {
			unlock()
			return
		}
		if !errors.Is(err, ErrRunning) || time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func waitForRun(t *testing.T, service *Service) Run {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		status, err := service.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if run := status.Runs[0]; run.State != "running" {
			service.runs.Wait()
			return run
		}
	}
	t.Fatal("the copy did not end")
	return Run{}
}

// checkClose needs a filled database: the end of the server stops a copy and removes its file.
func checkClose(t *testing.T, source string) {
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	server, to := startServer(t, &testServer{})
	to.hostKey = dialTest(t, to).hostKey
	base, stop := context.WithCancel(ctx)
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	service := &Service{pool: pool, schema: "teldrive", recipient: func(string) (age.Recipient, error) { return cheapRecipient(t), nil }}
	r, err := to.dial(base)
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	_, _, err = r.send(base, copyName("0123abcd", time.Now()), func(dst io.Writer) (Manifest, error) {
		return service.export(base, conn, testPassword, &stopAfter{Writer: dst, left: 1 << 20, stop: stop})
	}, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v", err)
	}
	if names := server.names(t); len(names) != 0 {
		t.Fatalf("files left: %v", names)
	}
}

type stopAfter struct {
	io.Writer
	left int
	stop func()
}

func (w *stopAfter) Write(p []byte) (int, error) {
	if w.left -= len(p); w.left < 0 {
		w.stop()
	}
	return w.Writer.Write(p)
}

func checkExpectedSchema(t *testing.T, migrated string) {
	conn := connect(t, migrated)
	tx, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	tables, err := readSchema(t.Context(), tx, "teldrive")
	if err != nil {
		t.Fatal(err)
	}
	if got := formatSchema(tables); got != expectedSchema {
		t.Fatalf("schema.txt is not what the migrations make; replace its content with:\n%s", got)
	}
	for name := range copiedOnly {
		if !slices.ContainsFunc(tables, func(table Table) bool { return table.Name == name }) {
			t.Errorf("table %s is left out but does not exist", name)
		}
	}
	applied, err := database.AppliedVersions(t.Context(), conn, "teldrive")
	if err != nil {
		t.Fatal(err)
	}
	known, err := database.KnownVersions()
	if err != nil || sameVersions(applied, known) != nil {
		t.Fatalf("applied %v, known %v, %v", applied, known, err)
	}
}
