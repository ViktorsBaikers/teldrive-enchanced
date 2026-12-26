//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"

	"github.com/tgdrive/teldrive/v2/internal/app"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/localtelegram"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

const (
	testName = "teldrive-test-0a1b2c3d"
	apiKey   = "td_cleanup_integration_test_key"
	userID   = 1001
)

// testDatabaseURL returns a new migrated database without open connections.
// B8_TEST_ADMIN_URL names a private test cluster; CI uses the approved fixture.
func testDatabaseURL(t *testing.T) string {
	t.Helper()
	admin := os.Getenv("B8_TEST_ADMIN_URL")
	if admin == "" {
		db := testpostgres.New(t)
		db.Pool.Close()
		return db.URL
	}
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal("connect to B8_TEST_ADMIN_URL failed")
	}
	raw := make([]byte, 4)
	rand.Read(raw)
	name := "tdp3_m3_test_" + hex.EncodeToString(raw)
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer conn.Close(context.Background())
		if _, err := conn.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	parsed, err := url.Parse(admin)
	if err != nil {
		t.Fatal("invalid B8_TEST_ADMIN_URL")
	}
	parsed.Path = "/" + name
	if err := database.Migrate(ctx, database.Config{URL: parsed.String()}); err != nil {
		t.Fatal(err)
	}
	return parsed.String()
}

type stand struct {
	t   *testing.T
	cfg config.Config
}

func newStand(t *testing.T) *stand {
	cfg := config.Default()
	cfg.Database.URL = testDatabaseURL(t)
	cfg.Telegram.Backend, cfg.Telegram.LocalRoot = "filesystem", t.TempDir()
	cfg.Telegram.RandomizePartNames, cfg.Telegram.AutoChannelCreate = false, false
	cfg.Jobs.RunWorkers, cfg.Cache.Images.Directory = false, ""
	cfg.Security.SigningKey = strings.Repeat("k", 32)
	cfg.Security.DataKey = base64.StdEncoding.EncodeToString(make([]byte, 32))
	cfg.Encryption.ActiveKeyVersion = 1
	cfg.Encryption.Keys = map[int32]string{1: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))}
	return &stand{t: t, cfg: cfg}
}

func (s *stand) sql(query string, args ...any) {
	s.t.Helper()
	if err := s.trySQL(query, args...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *stand) trySQL(query string, args ...any) error {
	conn, err := pgx.Connect(context.Background(), s.cfg.Database.URL)
	if err != nil {
		return err
	}
	defer conn.Close(context.Background())
	_, err = conn.Exec(context.Background(), query, args...)
	return err
}

func (s *stand) login() {
	s.sql("INSERT INTO teldrive.users (user_id, display_name, premium, role) VALUES ($1, 'b8', false, 'owner')", int64(userID))
	s.sql("SELECT teldrive.ensure_event_owner_incarnation('teldrive', $1)", int64(userID))
	s.sql("INSERT INTO teldrive.api_keys (user_id, name, key_prefix, secret_hash) VALUES ($1, 'b8', substring($2::text, 1, 16), public.digest($2::text, 'sha256'))", int64(userID), apiKey)
}

func (s *stand) storage() *telegramstore.GotdStorage {
	server, err := localtelegram.Open(s.cfg.Telegram.LocalRoot)
	if err != nil {
		s.t.Fatal(err)
	}
	runner, err := localtelegram.NewRunner(server)
	if err != nil {
		s.t.Fatal(err)
	}
	return telegramstore.NewGotdStorage(runner, nil)
}

func (s *stand) channel(name string) int64 {
	channel, err := s.storage().CreateChannel(context.Background(), userID, name)
	if err != nil {
		s.t.Fatal(err)
	}
	return channel.ID
}

// foreign puts a message into the channel that the test database does not know.
func (s *stand) foreign(channelID int64, name string, size int) int64 {
	part, err := s.storage().Upload(context.Background(), telegramstore.UploadRequest{
		UserID: userID, ChannelID: channelID, Name: name, Reader: bytes.NewReader(make([]byte, size)), Size: int64(size), Threads: 1,
	})
	if err != nil {
		s.t.Fatal(err)
	}
	return part.MessageID
}

type emulatorState struct {
	Channels map[string]any `json:"channels"`
	Messages map[string]struct {
		ChannelID  int64 `json:"channelId"`
		ID         int64 `json:"id"`
		DocumentID int64 `json:"documentId"`
	} `json:"messages"`
}

func (s *stand) state() (state emulatorState) {
	body, err := os.ReadFile(filepath.Join(s.cfg.Telegram.LocalRoot, "state.json"))
	if err != nil {
		s.t.Fatal(err)
	}
	if err := json.Unmarshal(body, &state); err != nil {
		s.t.Fatal(err)
	}
	return state
}

func (s *stand) messages(channelID int64) (ids []int64) {
	for _, m := range s.state().Messages {
		if m.ChannelID == channelID {
			ids = append(ids, m.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

// serve runs the real server on the stand and closes it after fn.
func (s *stand) serve(fn func(call func(method, path string, body []byte, want int) map[string]any)) {
	s.t.Helper()
	application, err := app.New(context.Background(), s.cfg, app.Dependencies{Version: "integration"})
	if err != nil {
		s.t.Fatal(err)
	}
	defer application.Close()
	server := httptest.NewServer(application.Handler())
	defer server.Close()
	fn(func(method, path string, body []byte, want int) map[string]any {
		s.t.Helper()
		request, _ := http.NewRequest(method, server.URL+"/api/v1"+path, bytes.NewReader(body))
		request.Header.Set("X-Api-Key", apiKey)
		request.Header.Set("Content-Type", "application/json")
		if strings.Contains(path, "/parts/") {
			request.Header.Set("Content-Type", "application/octet-stream")
		} else if method == http.MethodPost {
			request.Header.Set("Idempotency-Key", uuid.NewString())
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			s.t.Fatal(err)
		}
		defer response.Body.Close()
		text, _ := io.ReadAll(response.Body)
		if response.StatusCode != want {
			s.t.Fatalf("%s %s: status %d, want %d: %s", method, path, response.StatusCode, want, text)
		}
		result := map[string]any{}
		_ = json.Unmarshal(text, &result)
		return result
	})
}

const (
	partSize = 16 << 20
	plainLen = partSize + 12345
	smallLen = 12345
)

// prepared is a stand after a session: plain.bin in two parts, small.bin
// encrypted, the first part of cut.bin, and foreign messages before and after them in the same channel.
func prepared(t *testing.T) (s *stand, channelID int64, foreign []int64, m manifest) {
	s = newStand(t)
	channelID = s.channel(testName)
	foreign = append(foreign, s.foreign(channelID, "holiday.mkv", 1000))
	if err := installGuard(t.Context(), s.cfg, testName); err != nil {
		t.Fatal(err)
	}
	s.login()
	s.serve(func(call func(string, string, []byte, int) map[string]any) {
		call("POST", "/channels/sync", fmt.Appendf(nil, `{"channelIds":[%d]}`, channelID), 200)
		call("POST", fmt.Sprintf("/channels/%d/select", channelID), nil, 200)
		upload := func(name string, size int, encrypted, complete bool) {
			created := call("POST", "/uploads", fmt.Appendf(nil, `{"name":%q,"size":%d,"modTime":"2026-12-22T00:00:00Z","encryption":%t,"preferredPartSize":%d}`, name, size, encrypted, partSize), 201)
			id := created["id"].(string)
			for part, left := 1, size; left > 0; part, left = part+1, left-partSize {
				if !complete && part == 2 {
					break
				}
				call("PUT", fmt.Sprintf("/uploads/%s/parts/%d", id, part), make([]byte, min(left, partSize)), 201)
			}
			if complete {
				call("POST", "/uploads/"+id+"/complete", fmt.Appendf(nil, `{"size":%d}`, size), 201)
			}
		}
		upload("plain.bin", plainLen, false, true)
		upload("small.bin", smallLen, true, true)
		upload("cut.bin", plainLen, false, false)
	})
	foreign = append(foreign, s.foreign(channelID, "series.mkv", 2000))
	if got := len(s.messages(channelID)); got != 6 {
		t.Fatalf("prepared channel holds %d messages, want 6", got)
	}
	return s, channelID, foreign, manifest{Files: []manifestFile{
		{Name: "plain.bin", Messages: 2, Bytes: plainLen},
		{Name: "small.bin", Messages: 1, Bytes: contentcrypto.EncryptedSize(smallLen)},
		{Name: "cut.bin", Messages: 1, Bytes: partSize},
	}}
}

type spy struct {
	ignore  bool // answer a deletion without doing it
	deletes [][]int
	fail    func(input bin.Encoder, deletes int) error
	after   bool // fail after the request was applied
}

func (s *spy) wrap(next tg.Invoker) tg.Invoker {
	return telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		request, isDelete := input.(*tg.ChannelsDeleteMessagesRequest)
		if isDelete {
			s.deletes = append(s.deletes, request.ID)
		}
		var err error
		if s.fail != nil {
			err = s.fail(input, len(s.deletes))
		}
		if err != nil && !(s.after && isDelete) {
			return err
		}
		if isDelete && s.ignore {
			output.(*tg.MessagesAffectedMessages).PtsCount = len(request.ID)
			return nil
		}
		if invokeErr := next.Invoke(ctx, input, output); invokeErr != nil {
			return invokeErr
		}
		return err
	})
}

func TestCleanupDeletesOnlyRecordedMessages(t *testing.T) {
	s, channelID, foreign, m := prepared(t)
	var out bytes.Buffer
	requests := new(spy)
	if err := cleanup(t.Context(), s.cfg, m, false, &out, requests.wrap); err != nil {
		t.Fatal(err)
	}
	if len(requests.deletes) != 0 || len(s.messages(channelID)) != 6 {
		t.Fatal("a dry run deleted messages")
	}
	if text := out.String(); !strings.Contains(text, "plain.bin") || !strings.Contains(text, "4 messages") || strings.Contains(text, fmt.Sprint(channelID)) {
		t.Fatalf("dry run output: %q", text)
	}
	out.Reset()
	if err := cleanup(t.Context(), s.cfg, m, true, &out, requests.wrap); err != nil {
		t.Fatal(err)
	}
	if got := s.messages(channelID); !slices.Equal(got, foreign) {
		t.Fatalf("remaining messages %v, want the foreign ones %v", got, foreign)
	}
	if !strings.Contains(out.String(), "4 messages") {
		t.Fatalf("no plan before the deletion: %q", out.String())
	}
	requests.deletes = nil
	if err := cleanup(t.Context(), s.cfg, m, true, io.Discard, requests.wrap); err != nil {
		t.Fatalf("second run: %v", err)
	}
	if len(requests.deletes) != 0 || !slices.Equal(s.messages(channelID), foreign) {
		t.Fatal("the second run sent a deletion")
	}
}

// Every case must end with an error, without a single delete request.
func TestCleanupRefuses(t *testing.T) {
	s, channelID, _, m := prepared(t)
	other := s.channel("Films")
	s.foreign(other, "plain.bin.001", partSize)
	change := func(edit func(*manifest)) manifest {
		c := manifest{Files: slices.Clone(m.Files)}
		edit(&c)
		return c
	}
	disable := "ALTER TABLE teldrive.remote_write_receipts DISABLE TRIGGER USER;"
	enable := ";ALTER TABLE teldrive.remote_write_receipts ENABLE TRIGGER USER"
	nameRule := "ALTER TABLE b8_guard.channel DROP CONSTRAINT IF EXISTS channel_name_check;"
	noGuard := "ALTER TABLE teldrive.channels DISABLE TRIGGER USER;"
	guard := ";ALTER TABLE teldrive.channels ENABLE ALWAYS TRIGGER b8_only_test_channel"
	for name, test := range map[string]struct {
		m          manifest
		setup      string
		undo       string
		wantInText string
	}{
		"manifest count":   {m: change(func(c *manifest) { c.Files[0].Messages = 3 }), wantInText: "manifest"},
		"manifest size":    {m: change(func(c *manifest) { c.Files[0].Bytes++ }), wantInText: "manifest"},
		"manifest missing": {m: change(func(c *manifest) { c.Files = c.Files[:1] }), wantInText: "manifest"},
		"manifest extra": {m: change(func(c *manifest) {
			c.Files = append(c.Files, manifestFile{Name: "gone.bin", Messages: 1, Bytes: 1})
		}), wantInText: "manifest"},
		"manifest twice": {m: change(func(c *manifest) { c.Files = append(c.Files, c.Files[0]) }), wantInText: "manifest"},
		"manifest empty": {m: manifest{}, wantInText: "manifest"},
		"recorded in another channel": {m: m,
			setup:      disable + fmt.Sprintf("UPDATE teldrive.remote_write_receipts SET channel_id = %d WHERE part_no = 2", other) + enable,
			undo:       disable + fmt.Sprintf("UPDATE teldrive.remote_write_receipts SET channel_id = %d", channelID) + enable,
			wantInText: "channel"},
		"second channel": {m: m,
			setup:      noGuard + fmt.Sprintf("INSERT INTO teldrive.channels (channel_id, user_id, name) VALUES (%d, %d, 'Films')", other, userID) + guard,
			undo:       fmt.Sprintf("DELETE FROM teldrive.channels WHERE channel_id = %d", other),
			wantInText: "channel"},
		"wrong channel": {m: m,
			setup: noGuard + disable + fmt.Sprintf("UPDATE teldrive.channels SET channel_id = %d; UPDATE teldrive.remote_write_receipts SET channel_id = %d", other, other) + enable + guard,
			undo:  noGuard + disable + fmt.Sprintf("UPDATE teldrive.channels SET channel_id = %d; UPDATE teldrive.remote_write_receipts SET channel_id = %d", channelID, channelID) + enable + guard,

			wantInText: "channel"},
		"library title": {m: m,
			setup:      noGuard + disable + nameRule + fmt.Sprintf("UPDATE b8_guard.channel SET name = 'Films'; UPDATE teldrive.channels SET channel_id = %d, name = 'Films'; UPDATE teldrive.remote_write_receipts SET channel_id = %d", other, other) + enable + guard,
			undo:       noGuard + disable + nameRule + fmt.Sprintf("UPDATE b8_guard.channel SET name = 'teldrive-test-0a1b2c3d'; UPDATE teldrive.channels SET channel_id = %d, name = 'teldrive-test-0a1b2c3d'; UPDATE teldrive.remote_write_receipts SET channel_id = %d", channelID, channelID) + enable + guard,
			wantInText: "generated test title"},
		"two users": {m: m,
			setup:      disable + "UPDATE teldrive.remote_write_receipts SET user_id = 1002 WHERE part_no = 2" + enable,
			undo:       disable + fmt.Sprintf("UPDATE teldrive.remote_write_receipts SET user_id = %d", userID) + enable,
			wantInText: "one user"},
		"copied message": {m: m,
			setup:      disable + "UPDATE teldrive.remote_write_receipts SET origin_kind = 'copy', operation_id = upload_id, upload_id = NULL, result_file_id = gen_random_uuid(), cleanup_code = 'part_two' WHERE part_no = 2" + enable,
			undo:       disable + "UPDATE teldrive.remote_write_receipts SET origin_kind = 'upload', upload_id = operation_id, operation_id = NULL, cleanup_code = NULL WHERE part_no = 2" + enable,
			wantInText: "known size"},
		"guard missing": {m: m,
			setup:      "ALTER TABLE teldrive.channel_deletion_intents DISABLE TRIGGER b8_no_channel_deletion",
			undo:       "ALTER TABLE teldrive.channel_deletion_intents ENABLE ALWAYS TRIGGER b8_no_channel_deletion",
			wantInText: "guard"},
	} {
		t.Run(name, func(t *testing.T) {
			if test.setup != "" {
				s.sql(test.setup)
				defer s.sql(test.undo)
			}
			before := len(s.state().Messages)
			requests := new(spy)
			err := cleanup(t.Context(), s.cfg, test.m, true, io.Discard, requests.wrap)
			if err == nil || !strings.Contains(err.Error(), test.wantInText) {
				t.Fatalf("error = %v, want one about %q", err, test.wantInText)
			}
			if len(requests.deletes) != 0 || len(s.state().Messages) != before {
				t.Fatal("a refused cleanup sent a deletion")
			}
		})
	}
	t.Run("server still running", func(t *testing.T) {
		requests := new(spy)
		s.serve(func(func(string, string, []byte, int) map[string]any) {
			if err := cleanup(t.Context(), s.cfg, m, true, io.Discard, requests.wrap); err == nil || !strings.Contains(err.Error(), "server") {
				t.Fatalf("error = %v", err)
			}
		})
		if len(requests.deletes) != 0 {
			t.Fatal("deleted while the server was running")
		}
	})
	t.Run("too many messages", func(t *testing.T) {
		s.sql(`INSERT INTO teldrive.remote_write_receipts (id, row_kind, user_id, channel_id, message_id, origin_kind, upload_id, part_no, lease_token, state, lease_expires_at)
			SELECT gen_random_uuid(), 'message_attempt', user_id, channel_id, 100000 + n, 'upload', upload_id, 1, gen_random_uuid(), 'observed', now()
			FROM (SELECT * FROM teldrive.remote_write_receipts WHERE part_no = 2 LIMIT 1) r, generate_series(1, $1) n`, maxMessages-3)
		requests := new(spy)
		large := change(func(c *manifest) {
			c.Files[0].Messages += maxMessages - 3
			c.Files[0].Bytes += (maxMessages - 3) * partSize
		})
		if err := cleanup(t.Context(), s.cfg, large, true, io.Discard, requests.wrap); err == nil || !strings.Contains(err.Error(), "500") {
			t.Fatalf("error = %v", err)
		}
		if len(requests.deletes) != 0 {
			t.Fatal("deleted above the limit")
		}
	})
}

// A foreign document under an ID that we recorded stops the whole cleanup.
func TestCleanupRefusesReusedMessageID(t *testing.T) {
	for name, foreign := range map[string]struct {
		name string
		size int
	}{
		"other name": {"holiday.mkv", plainLen - partSize},
		"other size": {"plain.bin.002", plainLen - partSize + 1},
		"no suffix":  {"plain.bin", plainLen - partSize},
	} {
		t.Run(name, func(t *testing.T) {
			s, channelID, _, m := prepared(t)
			batchSize = 1
			defer func() { batchSize = 100 }()
			theirs := s.foreign(channelID, foreign.name, foreign.size)
			replacePart2(t, s, channelID, theirs)
			before := s.messages(channelID)
			requests := new(spy)
			err := cleanup(t.Context(), s.cfg, m, true, io.Discard, requests.wrap)
			if err == nil || !strings.Contains(err.Error(), "not ours") {
				t.Fatalf("error = %v", err)
			}
			if len(requests.deletes) != 0 || !slices.Equal(s.messages(channelID), before) {
				t.Fatal("a message was deleted")
			}
		})
	}
}

// replacePart2 lets the recorded ID of plain.bin.002 point to the foreign document.
func replacePart2(t *testing.T, s *stand, channelID, theirs int64) {
	t.Helper()
	name := filepath.Join(s.cfg.Telegram.LocalRoot, "state.json")
	body, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var state map[string]any
	if err := json.Unmarshal(body, &state); err != nil {
		t.Fatal(err)
	}
	var foreignDocument any
	messages := state["messages"].(map[string]any)
	for _, m := range messages {
		if row := m.(map[string]any); int64(row["id"].(float64)) == theirs {
			foreignDocument = row["documentId"]
		}
	}
	conn, err := pgx.Connect(t.Context(), s.cfg.Database.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	var ours int64
	if err := conn.QueryRow(t.Context(), "SELECT message_id FROM teldrive.remote_write_receipts WHERE part_no = 2").Scan(&ours); err != nil {
		t.Fatal(err)
	}
	for _, m := range messages {
		if row := m.(map[string]any); int64(row["id"].(float64)) == ours && int64(row["channelId"].(float64)) == channelID {
			row["documentId"] = foreignDocument
		}
	}
	body, _ = json.Marshal(state)
	if err := os.WriteFile(name, body, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCleanupStopsAndResumes(t *testing.T) {
	flood := tgerr.New(420, "FLOOD_WAIT_30")
	for name, test := range map[string]struct {
		spy  spy
		left int
	}{
		"flood wait on the check":    {spy{fail: func(in bin.Encoder, _ int) error { return failOn[*tg.ChannelsGetMessagesRequest](in, flood) }}, 6},
		"flood wait on the deletion": {spy{fail: func(in bin.Encoder, _ int) error { return failOn[*tg.ChannelsDeleteMessagesRequest](in, flood) }}, 6},
		"deletion without effect":    {spy{ignore: true}, 6},
		"cut after the first batch": {spy{after: true, fail: func(in bin.Encoder, n int) error {
			return failOn[*tg.ChannelsDeleteMessagesRequest](in, io.ErrUnexpectedEOF)
		}}, 5},
	} {
		t.Run(name, func(t *testing.T) {
			s, channelID, foreign, m := prepared(t)
			batchSize = 1
			defer func() { batchSize = 100 }()
			started := time.Now()
			if err := cleanup(t.Context(), s.cfg, m, true, io.Discard, test.spy.wrap); err == nil {
				t.Fatal("no error")
			}
			if len(test.spy.deletes) > 1 || time.Since(started) > 20*time.Second {
				t.Fatalf("went on after the failure: %d deletions", len(test.spy.deletes))
			}
			if got := len(s.messages(channelID)); got != test.left {
				t.Fatalf("%d messages left, want %d", got, test.left)
			}
			if err := cleanup(t.Context(), s.cfg, m, true, io.Discard, new(spy).wrap); err != nil {
				t.Fatalf("next run: %v", err)
			}
			if got := s.messages(channelID); !slices.Equal(got, foreign) {
				t.Fatalf("remaining messages %v, want %v", got, foreign)
			}
		})
	}
}

func failOn[T any](input bin.Encoder, err error) error {
	if _, ok := input.(T); ok {
		return err
	}
	return nil
}

type recordingStorage struct {
	*telegramstore.GotdStorage
	deletedChannels int
}

func (s *recordingStorage) DeleteChannel(ctx context.Context, userID, channelID int64) error {
	s.deletedChannels++
	return s.GotdStorage.DeleteChannel(ctx, userID, channelID)
}

func TestGuardStopsChannelDeletionBeforeTelegram(t *testing.T) {
	for _, guarded := range []bool{false, true} {
		t.Run(fmt.Sprintf("guarded=%t", guarded), func(t *testing.T) {
			s := newStand(t)
			channelID := s.channel(testName)
			if guarded {
				if err := installGuard(t.Context(), s.cfg, testName); err != nil {
					t.Fatal(err)
				}
			}
			s.login()
			storage := &recordingStorage{GotdStorage: s.storage()}
			application, err := app.New(t.Context(), s.cfg, app.Dependencies{Storage: storage, Version: "integration"})
			if err != nil {
				t.Fatal(err)
			}
			defer application.Close()
			s.sql("INSERT INTO teldrive.channels (channel_id, user_id, name) VALUES ($1, $2, $3)", channelID, int64(userID), testName)
			request := httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/api/v1/channels/%d", channelID), nil)
			request.Header.Set("X-Api-Key", apiKey)
			response := httptest.NewRecorder()
			application.Handler().ServeHTTP(response, request)
			want, wantStatus := 1, http.StatusNoContent
			if guarded {
				want, wantStatus = 0, http.StatusInternalServerError
			}
			if response.Code != wantStatus || storage.deletedChannels != want || len(s.state().Channels) != 1-want {
				t.Fatalf("status %d, remote deletions %d, channels %d", response.Code, storage.deletedChannels, len(s.state().Channels))
			}
		})
	}
}

func TestGuardAdmitsOnlyTheTestChannel(t *testing.T) {
	s := newStand(t)
	test, library, twin := s.channel(testName), s.channel("Films"), s.channel(testName)
	if _, err := checkGuard(t.Context(), s.cfg); err == nil {
		t.Fatal("an unguarded database passed the check")
	}
	for _, name := range []string{"Films and series", "teldrive-test-0A1B2C3D", "my teldrive-test-0a1b2c3d", "teldrive-test-0a1b2c3d4"} {
		if err := installGuard(t.Context(), s.cfg, name); err == nil {
			t.Fatalf("the channel name %q was accepted", name)
		}
	}
	if err := installGuard(t.Context(), s.cfg, testName); err != nil {
		t.Fatal(err)
	}
	if n, err := checkGuard(t.Context(), s.cfg); err != nil || n != 0 {
		t.Fatalf("channels %d, error %v", n, err)
	}
	s.login()
	s.serve(func(call func(string, string, []byte, int) map[string]any) {
		sync := func(want int, ids ...int64) {
			t.Helper()
			body, _ := json.Marshal(map[string]any{"channelIds": ids})
			call("POST", "/channels/sync", body, want)
		}
		sync(500, library)
		sync(500, test, library)
		sync(500, test, twin)
		sync(200, test)
		sync(200, test)
		sync(500, twin)
	})
	if n, err := checkGuard(t.Context(), s.cfg); err != nil || n != 1 {
		t.Fatalf("channels %d, error %v", n, err)
	}
	if err := s.trySQL("UPDATE teldrive.channels SET name = 'Films'"); err == nil {
		t.Fatal("the channel row could be renamed")
	}
	s.sql("ALTER TABLE teldrive.channels DISABLE TRIGGER b8_only_test_channel")
	if _, err := checkGuard(t.Context(), s.cfg); err == nil {
		t.Fatal("a disabled channel guard passed the check")
	}
}

func TestInstallGuardRefusesUsedDatabase(t *testing.T) {
	s := newStand(t)
	s.login()
	if err := installGuard(t.Context(), s.cfg, testName); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("error = %v", err)
	}
	if err := s.trySQL("SELECT 1 FROM b8_guard.channel"); err == nil {
		t.Fatal("the refused installation left objects behind")
	}
}

func TestIsOursNeedsOurChannelAndDocument(t *testing.T) {
	message := func(edit func(*tg.Message, *tg.Document)) *tg.Message {
		document := &tg.Document{Size: 5, Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: "a.bin"}}}
		m := &tg.Message{ID: 1, PeerID: &tg.PeerChannel{ChannelID: 7}, Media: &tg.MessageMediaDocument{Document: document}}
		edit(m, document)
		return m
	}
	messages := map[int64]recorded{1: {file: "a.bin", document: "a.bin", size: 5}}
	if !isOurs(message(func(*tg.Message, *tg.Document) {}), 7, messages) {
		t.Fatal("our message was refused")
	}
	for name, edit := range map[string]func(*tg.Message, *tg.Document){
		"unknown ID": func(m *tg.Message, d *tg.Document) {
			m.ID, d.Size, d.Attributes = 2, 0, []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{}}
		},
		"other channel": func(m *tg.Message, _ *tg.Document) { m.PeerID = &tg.PeerChannel{ChannelID: 8} },
		"private chat":  func(m *tg.Message, _ *tg.Document) { m.PeerID = &tg.PeerUser{UserID: 7} },
		"text":          func(m *tg.Message, _ *tg.Document) { m.Media = nil },
		"no name":       func(_ *tg.Message, d *tg.Document) { d.Attributes = nil },
	} {
		if isOurs(message(edit), 7, messages) {
			t.Errorf("%s was accepted", name)
		}
	}
}
