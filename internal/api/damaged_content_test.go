package api

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

func TestDamagedContentIsToldAndNotRetried(t *testing.T) {
	const block = contentcrypto.BlockDataSize
	cipher, err := contentcrypto.NewCipher("the key", "salt")
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := cipher.EncryptData(bytes.NewReader(make([]byte, 4*block)))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := io.ReadAll(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	stored[contentcrypto.EncryptedSize(2*block)+20] ^= 1
	file := &sqlcgen.File{
		ID: pgtype.UUID{Bytes: uuid.New(), Valid: true}, UserID: 1, Name: "damaged.mkv", Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive,
		Size: pgtype.Int8{Int64: 4 * block, Valid: true}, ModTime: pgtype.Timestamptz{Time: time.Now(), Valid: true},
		Encryption: true, EncryptionKeyVersion: pgtype.Int4{Int32: 1, Valid: true},
	}
	parts := []*sqlcgen.FilePart{{
		PartNo: 1, ChannelID: 10, MessageID: 20, Salt: pgtype.Text{String: "salt", Valid: true},
		PlainSize: file.Size, StoredSize: pgtype.Int8{Int64: int64(len(stored)), Valid: true},
	}}
	place := map[string]any{"part": int64(1), "message_id": int64(20), "block": int64(2)}
	for name, test := range map[string]struct {
		offset int64
		key    string
		status int // of the problem; 0 when the answer has begun
		code   string
		event  string
		attrs  map[string]any
	}{
		"at the damaged place": {2*block + 5, "the key", http.StatusGone, "content_unavailable", "api.content_damaged",
			map[string]any{"error_kind": "content_damaged", "error_reason": "encrypted block authentication failed"}},
		"behind good bytes": {0, "the key", 0, "", "api.content_damaged", map[string]any{"error_kind": "content_damaged"}},
		"with a wrong key": {2*block + 5, "a wrong key", http.StatusBadGateway, "telegram_read_failed", "",
			map[string]any{"error_reason": "encrypted block authentication failed"}},
	} {
		t.Run(name, func(t *testing.T) {
			capture := &captureRecords{}
			previous := slog.Default()
			slog.SetDefault(slog.New(capture))
			t.Cleanup(func() { slog.SetDefault(previous) })
			handler := NewRawHandler(&Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{data: stored}, transfer.StaticKeyProvider{1: test.key})})
			ctx, notes := WithRequestNotes(t.Context())
			response := httptest.NewRecorder()
			err := handler.streamFile(ctx, response, 1, file.ID.Bytes, file, gen.NewOptString(fmt.Sprintf("bytes=%d-", test.offset)), gen.OptETag{}, gen.OptString{}, false)
			problem, _ := errors.AsType[*Problem](err)
			if test.status == 0 && (err != nil || response.Body.Len() != 2*block) || test.status != 0 && (problem == nil || problem.Status != test.status || problem.Code != test.code || response.Body.Len() != 0) {
				t.Fatalf("streamFile() = %#v after %d bytes", err, response.Body.Len())
			}
			attrs := map[string]any{}
			for _, record := range capture.records {
				if record.Level < slog.LevelWarn {
					continue
				}
				if record.Message != test.event {
					t.Fatalf("log line %s", record.Message)
				}
				record.Attrs(func(attr slog.Attr) bool { attrs[attr.Key] = attr.Value.Any(); return true })
			}
			if test.event == "" { // the line of the request tells it
				ErrorHandler(ctx, response, httptest.NewRequest(http.MethodGet, "/", nil), err)
				for _, attr := range notes.Attrs {
					attrs[attr.Key] = attr.Value.Any()
				}
			} else if notes.Logged != true || attrs["reason"] == "" || attrs["user_id"] != int64(1) || attrs["file_id"] != uuid.UUID(file.ID.Bytes) {
				t.Errorf("attrs = %v", attrs)
			}
			want := maps.Clone(test.attrs)
			maps.Copy(want, place)
			for key, value := range want {
				if attrs[key] != value {
					t.Errorf("%s = %v, want %v", key, attrs[key], value)
				}
			}
		})
	}
}
