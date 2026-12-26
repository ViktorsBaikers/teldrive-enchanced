//go:build integration

package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	api "github.com/tgdrive/teldrive/v2/internal/api"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

const shutdownFileSize = 1 << 20

type shutdownAuthenticator struct{}

func (shutdownAuthenticator) AuthenticateBearer(context.Context, string) (api.Identity, error) {
	return api.Identity{UserID: 1001}, nil
}

func (shutdownAuthenticator) AuthenticateAPIKey(context.Context, string) (api.Identity, error) {
	return api.Identity{UserID: 1001}, nil
}

// stuckStorage serves ready bytes of every part and then waits for the request to end.
type stuckStorage struct {
	telegramstore.Storage
	ready  int
	opened chan struct{}
}

func (s stuckStorage) OpenRange(ctx context.Context, _ telegramstore.RangeRequest) (io.ReadCloser, error) {
	s.opened <- struct{}{}
	return io.NopCloser(io.MultiReader(strings.NewReader(strings.Repeat("x", s.ready)), stuckReader{ctx})), nil
}

type stuckReader struct{ ctx context.Context }

func (r stuckReader) Read([]byte) (int, error) {
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

type servedApp struct {
	t       *testing.T
	url     string
	address string
	pool    *pgxpool.Pool
	stop    context.CancelFunc
	served  chan error
	log     *recordHandler
}

func serveApp(t *testing.T, timeout time.Duration, storage telegramstore.Storage) *servedApp {
	t.Helper()
	db := testpostgres.New(t)
	cfg := config.Default()
	cfg.Database.URL = db.URL
	cfg.Telegram.AppID = 12345
	cfg.Telegram.AppHash = "telegram-app-hash"
	cfg.Security.SigningKey = "0123456789abcdef0123456789abcdef"
	cfg.Security.DataKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	cfg.HTTP.ShutdownTimeout = timeout
	cfg.Jobs.RunWorkers = false

	records := &recordHandler{}
	previous := slog.Default()
	slog.SetDefault(slog.New(records))
	t.Cleanup(func() { slog.SetDefault(previous) })

	application, err := New(context.Background(), cfg, Dependencies{
		Storage: storage, Authenticator: shutdownAuthenticator{}, Logger: slog.New(records), Version: "integration",
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := &servedApp{t: t, url: "http://" + listener.Addr().String(), address: listener.Addr().String(), pool: db.Pool, stop: stop, served: make(chan error, 1), log: records}
	go func() { served.served <- application.Serve(ctx, listener) }()
	t.Cleanup(func() {
		stop()
		_ = application.Close()
	})
	if _, err := db.Pool.Exec(context.Background(), "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	return served
}

func (s *servedApp) addFile(name, kind string) uuid.UUID {
	s.t.Helper()
	id := uuid.New()
	var size any
	if kind == "file" {
		size = shutdownFileSize
	}
	if _, err := s.pool.Exec(context.Background(), `
INSERT INTO files (id,user_id,name,kind,size,encryption,status,mod_time)
VALUES ($1,1001,$2,$3::file_kind,$4,false,'active',now())`, id, name, kind, size); err != nil {
		s.t.Fatal(err)
	}
	if kind == "file" {
		if _, err := s.pool.Exec(context.Background(), `
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size)
VALUES ($1,1,9001,$2,$3,$3)`, id, time.Now().UnixNano(), size); err != nil {
			s.t.Fatal(err)
		}
	}
	return id
}

type shutdownAnswer struct {
	name, body string
	status     int
	retryAfter string
	length     int64
	err        error
	bodyErr    error
}

func (s *servedApp) send(ctx context.Context, answers chan<- shutdownAnswer, name, method, path, body string) {
	request, err := http.NewRequestWithContext(ctx, method, s.url+path, strings.NewReader(body))
	if err != nil {
		s.t.Error(err)
		return
	}
	request.Header.Set("Authorization", "Bearer test")
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", uuid.NewString())
	go func() {
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			answers <- shutdownAnswer{name: name, err: err}
			return
		}
		defer response.Body.Close()
		data, bodyErr := io.ReadAll(response.Body)
		answers <- shutdownAnswer{name: name, body: string(data), status: response.StatusCode, retryAfter: response.Header.Get("Retry-After"), length: response.ContentLength, bodyErr: bodyErr}
	}()
}

// lockOwner makes every catalog change of the test user wait until the returned function is called.
func (s *servedApp) lockOwner() func() {
	s.t.Helper()
	tx, err := s.pool.Begin(context.Background())
	if err != nil {
		s.t.Fatal(err)
	}
	if err := lifecycle.LockOwnerTx(context.Background(), tx, 1001); err != nil {
		s.t.Fatal(err)
	}
	release := func() { _ = tx.Rollback(context.Background()) }
	s.t.Cleanup(release)
	return release
}

func (s *servedApp) waitForBlocked(want int) {
	s.t.Helper()
	s.eventually("requests waiting for the owner lock", func() bool {
		var waiting int
		if err := s.pool.QueryRow(context.Background(), `
SELECT count(*) FROM pg_locks JOIN pg_database ON pg_database.oid = pg_locks.database
WHERE NOT granted AND locktype = 'advisory' AND datname = current_database()`).Scan(&waiting); err != nil {
			s.t.Fatal(err)
		}
		return waiting == want
	})
}

func (s *servedApp) eventually(what string, done func() bool) {
	s.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			s.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (s *servedApp) waitForStop(limit time.Duration) {
	s.t.Helper()
	select {
	case err := <-s.served:
		if err != nil {
			s.t.Fatalf("Serve() = %v", err)
		}
	case <-time.After(limit):
		s.t.Fatalf("server still running %v after the stop", limit)
	}
}

// checkLog fails on any ERROR record and wants completion on every request record of operation.
func (s *servedApp) checkLog(completion string, operations ...string) {
	s.t.Helper()
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	seen := 0
	for _, record := range s.log.records {
		attrs := recordAttrs(record)
		if record.Level >= slog.LevelError {
			s.t.Errorf("ERROR record %q: %v", record.Message, attrs)
		}
		operation, _ := attrs["operation"].(string)
		if record.Message == "http.request" && slices.Contains(operations, operation) {
			seen++
			if attrs["completion"] != completion {
				s.t.Errorf("%s completion = %v, want %s", operation, attrs["completion"], completion)
			}
		}
	}
	if seen != len(operations) {
		s.t.Errorf("%d request records, want %d", seen, len(operations))
	}
}

func checkUnavailable(t *testing.T, answer shutdownAnswer) {
	t.Helper()
	var body struct {
		Error struct{ Code, Message string }
	}
	if err := json.Unmarshal([]byte(answer.body), &body); err != nil || answer.status != http.StatusServiceUnavailable ||
		answer.retryAfter != "1" || body.Error.Code != "service_unavailable" || body.Error.Message == "" {
		t.Errorf("%s: client got status %d, Content-Length %d, Retry-After %q, body %q, error %v; want 503, 1 and a JSON error",
			answer.name, answer.status, answer.length, answer.retryAfter, answer.body, errors.Join(answer.err, answer.bodyErr))
	}
}

func TestShutdownAnswersBlockedMutationsWith503(t *testing.T) {
	s := serveApp(t, 2*time.Second, stuckStorage{})
	target := s.addFile("target", "folder")
	trashed, renamed, moved := s.addFile("trashed", "folder"), s.addFile("renamed", "folder"), s.addFile("moved", "folder")
	s.lockOwner()
	answers := make(chan shutdownAnswer, 3)
	s.send(t.Context(), answers, "DELETE", http.MethodDelete, "/api/v1/files/"+trashed.String(), "")
	s.send(t.Context(), answers, "PATCH rename", http.MethodPatch, "/api/v1/files/"+renamed.String(), `{"name":"new"}`)
	s.send(t.Context(), answers, "POST move", http.MethodPost, "/api/v1/files/"+moved.String()+"/move", `{"parentId":"`+target.String()+`","conflictPolicy":"fail"}`)
	s.waitForBlocked(3)

	s.stop()
	for range 3 {
		checkUnavailable(t, <-answers)
	}
	s.waitForStop(3 * time.Second)
	var unchanged int
	if err := s.pool.QueryRow(t.Context(), "SELECT count(*) FROM files WHERE status='active' AND parent_id IS NULL AND name IN ('target','trashed','renamed','moved')").Scan(&unchanged); err != nil || unchanged != 4 {
		t.Errorf("unchanged files = %d, %v, want 4", unchanged, err)
	}
	s.checkLog("server_shutdown", "TrashFile", "UpdateFile", "MoveFile")
}

func TestShutdownLetsAShortMutationFinish(t *testing.T) {
	s := serveApp(t, 20*time.Second, stuckStorage{})
	id := s.addFile("trashed", "folder")
	release := s.lockOwner()
	answers := make(chan shutdownAnswer, 1)
	s.send(t.Context(), answers, "DELETE", http.MethodDelete, "/api/v1/files/"+id.String(), "")
	s.waitForBlocked(1)

	s.stop()
	s.eventually("the listener to close", func() bool {
		conn, err := net.Dial("tcp", s.address)
		if err == nil {
			_ = conn.Close()
		}
		return err != nil
	})
	release()
	if answer := <-answers; answer.status != http.StatusNoContent {
		t.Errorf("client got status %d, body %q, error %v; want 204", answer.status, answer.body, answer.err)
	}
	s.waitForStop(5 * time.Second)
	var status string
	if err := s.pool.QueryRow(t.Context(), "SELECT status FROM files WHERE id=$1", id).Scan(&status); err != nil || status != "trashed" {
		t.Errorf("file status = %q, %v, want trashed", status, err)
	}
	s.checkLog("complete", "TrashFile")
}

func TestShutdownEndsStreamsAtOnce(t *testing.T) {
	for _, test := range []struct {
		name  string
		ready int
		check func(*testing.T, shutdownAnswer)
	}{
		{"before the first byte", 0, checkUnavailable},
		{"in the body", 300 << 10, func(t *testing.T, answer shutdownAnswer) {
			if answer.status != http.StatusOK || !errors.Is(answer.bodyErr, io.ErrUnexpectedEOF) {
				t.Errorf("client got status %d, body error %v; want 200 and a cut body", answer.status, answer.bodyErr)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			storage := stuckStorage{ready: test.ready, opened: make(chan struct{}, 8)}
			s := serveApp(t, 20*time.Second, storage)
			id := s.addFile("film", "file")
			events, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.url+"/api/v1/events", nil)
			if err != nil {
				t.Fatal(err)
			}
			events.Header.Set("Authorization", "Bearer test")
			stream, err := http.DefaultClient.Do(events)
			if err != nil || stream.StatusCode != http.StatusOK {
				t.Fatalf("event stream = %v, %v", stream, err)
			}
			defer stream.Body.Close()
			answers := make(chan shutdownAnswer, 1)
			s.send(t.Context(), answers, "download", http.MethodGet, "/api/v1/files/"+id.String()+"/content", "")
			<-storage.opened

			s.stop()
			s.waitForStop(5 * time.Second)
			test.check(t, <-answers)
			if _, err := io.ReadAll(stream.Body); err != nil {
				t.Errorf("event stream ended with %v", err)
			}
			s.checkLog("server_shutdown", "DownloadFileLegacy")
		})
	}
}

func TestClientDisconnectIsNotAnErrorRecord(t *testing.T) {
	s := serveApp(t, 2*time.Second, stuckStorage{})
	id := s.addFile("trashed", "folder")
	s.lockOwner()
	ctx, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	answers := make(chan shutdownAnswer, 1)
	s.send(ctx, answers, "DELETE", http.MethodDelete, "/api/v1/files/"+id.String(), "")
	s.waitForBlocked(1)

	disconnect()
	<-answers
	s.eventually("the request record", func() bool {
		s.log.mu.Lock()
		defer s.log.mu.Unlock()
		return slices.ContainsFunc(s.log.records, func(record slog.Record) bool { return record.Message == "http.request" })
	})
	s.checkLog("client_cancel", "TrashFile")
}
