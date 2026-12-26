package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgtype"

	api "github.com/tgdrive/teldrive/v2/internal/api"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/health"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/localtelegram"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

const (
	logTestUser = 1001
	logTestSize = 1 << 20
)

type logTestAuth struct{ api.Authenticator }

func (logTestAuth) AuthenticateBearer(context.Context, string) (api.Identity, error) {
	return api.Identity{UserID: logTestUser}, nil
}

type logTestParts map[uuid.UUID][]*sqlcgen.FilePart

func (p logTestParts) Get(_ context.Context, _ int64, id uuid.UUID) (*sqlcgen.File, error) {
	return logTestFile(logTestSize), nil
}

func (p logTestParts) Parts(_ context.Context, _ int64, id uuid.UUID) ([]*sqlcgen.FilePart, error) {
	return p[id], nil
}

func logTestFile(size int64) *sqlcgen.File {
	return &sqlcgen.File{
		ID: dbtypes.UUID(uuid.New()), UserID: logTestUser, Name: "Test film.mkv", Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive,
		Size: pgtype.Int8{Int64: size, Valid: true}, ModTime: dbtypes.Time(time.Now()),
	}
}

type logTestUploads struct {
	transfer.UploadCatalog
	session *sqlcgen.UploadSession
}

func (c logTestUploads) Get(context.Context, int64, uuid.UUID) (*sqlcgen.UploadSession, error) {
	return c.session, nil
}

func (logTestUploads) GetPart(context.Context, int64, uuid.UUID, int32) (*sqlcgen.UploadPart, error) {
	return nil, uploads.ErrNotFound
}

func (logTestUploads) ClaimPart(context.Context, uploads.ClaimPartInput) (*uploads.ClaimPartResult, error) {
	return &uploads.ClaimPartResult{Part: &sqlcgen.UploadPart{LeaseExpiresAt: dbtypes.Time(time.Now().Add(time.Minute))}, LeaseToken: uuid.New()}, nil
}

func (logTestUploads) FailPart(context.Context, uploads.FailPartInput) (*sqlcgen.UploadPart, error) {
	return nil, nil
}

func (logTestUploads) Resolve(context.Context, int64, int64) (int64, error) { return 1, nil }

func (logTestUploads) Reserve(context.Context, lifecycle.ReserveInput) (*sqlcgen.RemoteWriteReceipt, error) {
	return nil, nil
}

func (logTestUploads) Observe(context.Context, lifecycle.ObserveInput) (*sqlcgen.RemoteWriteReceipt, error) {
	return nil, nil
}

func (logTestUploads) RecoverWithinBudget(context.Context, int64, []uuid.UUID) error { return nil }

// logTestStorage is the emulator until fail is set.
type logTestStorage struct {
	telegramstore.Storage
	fail error
}

func (s *logTestStorage) Upload(ctx context.Context, request telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	if s.fail != nil {
		return telegramstore.StoredPart{}, s.fail
	}
	return s.Storage.Upload(ctx, request)
}

func (s *logTestStorage) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	if s.fail != nil {
		return nil, s.fail
	}
	return s.Storage.OpenRange(ctx, request)
}

// TestLogLinesOfOneEvent sends requests through the whole server, with the Telegram emulator behind it, and reads the log at info.
func TestLogLinesOfOneEvent(t *testing.T) {
	var out bytes.Buffer
	logger, err := logging.NewLogger(&out, "info", "json")
	if err != nil {
		t.Fatal(err)
	}
	previous := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(previous) })

	emulator, err := localtelegram.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner, err := localtelegram.NewRunner(emulator)
	if err != nil {
		t.Fatal(err)
	}
	storage := &logTestStorage{Storage: telegramstore.NewGotdStorage(runner, nil)}
	channel, err := storage.CreateChannel(t.Context(), logTestUser, "storage")
	if err != nil {
		t.Fatal(err)
	}
	const size = logTestSize / 2
	film, lost, half := uuid.New(), uuid.New(), uuid.New()
	parts := logTestParts{}
	for i, id := range []uuid.UUID{film, film, lost, lost, half, half} {
		stored, err := storage.Upload(t.Context(), telegramstore.UploadRequest{UserID: logTestUser, ChannelID: channel.ID, Name: "part", Reader: bytes.NewReader(make([]byte, size)), Size: size, Threads: 1})
		if err != nil {
			t.Fatal(err)
		}
		parts[id] = append(parts[id], &sqlcgen.FilePart{
			PartNo: int32(i%2 + 1), ChannelID: stored.ChannelID, MessageID: stored.MessageID,
			PlainSize: pgtype.Int8{Int64: size, Valid: true}, StoredSize: pgtype.Int8{Int64: size, Valid: true},
		})
	}
	if err := storage.DeleteMessages(t.Context(), logTestUser, channel.ID, []int64{parts[lost][0].MessageID, parts[lost][1].MessageID, parts[half][1].MessageID}); err != nil {
		t.Fatal(err)
	}
	session := &sqlcgen.UploadSession{ID: dbtypes.UUID(uuid.New()), UserID: logTestUser, Name: "new.mkv", ExpectedSize: 100, PartSize: 100, State: sqlcgen.UploadStateOpen}
	pool := onepool.New(t, map[string]any{"GetFileForUser": logTestFile(logTestSize), "GetUploadSessionAnyOwner": session})
	fake := logTestUploads{session: session}
	handler := api.NewHandler(
		catalog.NewService(pool, nil), uploads.NewService(pool, time.Hour),
		transfer.NewPipeline(fake, fake, storage, nil, transfer.Config{Receipts: fake}),
		transfer.NewDownloader(parts, storage, nil), health.NewService("test", pool), 0, nil,
	)
	server, err := api.NewServer(handler, api.NewSecurity(logTestAuth{}))
	if err != nil {
		t.Fatal(err)
	}
	mux := chi.NewRouter()
	mux.Use(requestIDMiddleware, httpRequestLogger(logger, nil, server))
	routeApplication(mux, server, nil)

	send := func(method, path, ranges string, body io.Reader, status int) {
		t.Helper()
		request := httptest.NewRequest(method, path, body)
		request.Header.Set("Authorization", "Bearer test")
		request.Header.Set("Content-Type", "application/octet-stream")
		request.Header.Set("Content-Length", strconv.FormatInt(request.ContentLength, 10))
		if ranges != "" {
			request.Header.Set("Range", ranges)
		}
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		if response.Code != status {
			t.Fatalf("%s %s = %d %s, want %d", method, path, response.Code, response.Body, status)
		}
	}
	for _, scenario := range []struct {
		name  string
		send  func()
		lines int
		want  []string
	}{
		{"60 reads of a film that is gone from Telegram", func() {
			for i := range 60 {
				send(http.MethodGet, "/api/v1/files/"+lost.String()+"/content", fmt.Sprintf("bytes=%d-", i*4096), nil, http.StatusGone)
			}
		}, 1, []string{`"level":"WARN"`, "api.content_unavailable", lost.String(), "Test film.mkv", "did not find a part of the content", "open it again there"}},
		{"10 reads of a film whose second part is gone", func() {
			for range 10 {
				send(http.MethodGet, "/api/v1/files/"+half.String()+"/content", "bytes=0-", nil, http.StatusPartialContent)
			}
		}, 1, []string{`"level":"WARN"`, "api.content_unavailable", half.String()}},
		{"a film read in 256 ranges", func() {
			for i := range 256 {
				send(http.MethodGet, "/api/v1/files/"+film.String()+"/content", fmt.Sprintf("bytes=%d-%d", i*4096, i*4096+4095), nil, http.StatusPartialContent)
			}
		}, 0, nil},
		{"20 health checks", func() {
			for range 20 {
				send(http.MethodGet, "/health/live", "", nil, http.StatusOK)
			}
		}, 0, nil},
		{"a read that Telegram does not answer", func() {
			storage.fail = errors.New("engine was closed")
			send(http.MethodGet, "/api/v1/files/"+film.String()+"/content", "bytes=0-", nil, http.StatusBadGateway)
		}, 1, []string{`"level":"ERROR"`, "http.request", `"code":"telegram_read_failed"`, `"error_kind":"upstream"`, film.String()}},
		{"a part that Telegram did not take", func() {
			send(http.MethodPut, "/api/v1/uploads/"+uuid.UUID(session.ID.Bytes).String()+"/parts/1", "", bytes.NewReader(make([]byte, 100)), http.StatusInternalServerError)
		}, 1, []string{`"level":"ERROR"`, "http.request", "telegram_upload_failed", uuid.UUID(session.ID.Bytes).String(), "send it again"}},
		{"a part for a channel that is gone", func() {
			storage.fail = &telegramstore.ChannelUnavailableError{ChannelID: channel.ID, Err: tgerr.New(400, "CHANNEL_PRIVATE")}
			send(http.MethodPut, "/api/v1/uploads/"+uuid.UUID(session.ID.Bytes).String()+"/parts/1", "", bytes.NewReader(make([]byte, 100)), http.StatusConflict)
		}, 1, []string{`"level":"WARN"`, "http.request", `"code":"channel_unavailable"`, `"telegram_error":"CHANNEL_PRIVATE"`, fmt.Sprintf(`"channel_id":%d`, channel.ID)}},
	} {
		out.Reset()
		scenario.send()
		log := out.String()
		if got := strings.Count(log, "\n"); got != scenario.lines {
			t.Errorf("%s: %d lines, want %d", scenario.name, got, scenario.lines)
		}
		for _, want := range scenario.want {
			if !strings.Contains(log, want) {
				t.Errorf("%s: the log does not say %q: %s", scenario.name, want, log)
			}
		}
	}
}
