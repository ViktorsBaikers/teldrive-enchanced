package localtelegram_test

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/localtelegram"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func TestServerPersistsGotdStorageLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()

	server, err := localtelegram.Open(root)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	runner, err := localtelegram.NewRunner(server)
	if err != nil {
		t.Fatalf("NewRunner() error = %v", err)
	}
	storage := telegramstore.NewGotdStorage(runner, nil)

	channel, err := storage.CreateChannel(ctx, 1001, "rclone")
	if err != nil {
		t.Fatalf("CreateChannel() error = %v", err)
	}
	if channel.ID <= 0 || channel.Name != "rclone" {
		t.Fatalf("channel = %#v", channel)
	}
	account, err := telegramstore.NewGotdAccount(runner)
	if err != nil {
		t.Fatalf("NewGotdAccount() error = %v", err)
	}
	discovered, err := account.DiscoverChannels(ctx, 1001)
	if err != nil {
		t.Fatalf("DiscoverChannels() error = %v", err)
	}
	if len(discovered) != 1 || discovered[0].ID != channel.ID || discovered[0].Name != channel.Name {
		t.Fatalf("discovered channels = %#v", discovered)
	}
	if photo, found, err := account.ProfilePhoto(ctx, 1001); err != nil || found || len(photo.Content) != 0 {
		t.Fatalf("ProfilePhoto() = %#v, %t, %v", photo, found, err)
	}

	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	stored, err := storage.Upload(ctx, telegramstore.UploadRequest{
		UserID: 1001, ChannelID: channel.ID, Name: "payload.bin",
		Reader: bytes.NewReader(payload), Size: int64(len(payload)), Threads: 4,
	})
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	assertRange(t, storage, stored, 101, 4096, payload[101:101+4096])

	copied, err := storage.CopyPart(ctx, 1001, stored.ChannelID, stored.MessageID, channel.ID)
	if err != nil {
		t.Fatalf("CopyPart() error = %v", err)
	}
	if err := storage.DeleteMessages(ctx, 1001, channel.ID, []int64{stored.MessageID}); err != nil {
		t.Fatalf("DeleteMessages(source) error = %v", err)
	}

	reopened, err := localtelegram.Open(root)
	if err != nil {
		t.Fatalf("reopen emulator: %v", err)
	}
	reopenedRunner, err := localtelegram.NewRunner(reopened)
	if err != nil {
		t.Fatal(err)
	}
	reopenedStorage := telegramstore.NewGotdStorage(reopenedRunner, nil)
	assertRange(t, reopenedStorage, copied, 0, int64(len(payload)), payload)

	if err := reopenedStorage.DeleteMessages(ctx, 1001, channel.ID, []int64{copied.MessageID}); err != nil {
		t.Fatalf("DeleteMessages(copy) error = %v", err)
	}
	documentEntries, err := os.ReadDir(filepath.Join(root, "documents"))
	if err != nil {
		t.Fatalf("read documents: %v", err)
	}
	if len(documentEntries) != 0 {
		t.Fatalf("unreferenced documents remain: %v", documentEntries)
	}
	if err := reopenedStorage.DeleteChannel(ctx, 1001, channel.ID); err != nil {
		t.Fatalf("DeleteChannel() error = %v", err)
	}
}

func TestOpenReadOnlyDoesNotMutateAndListsHistory(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()

	server, err := localtelegram.Open(root)
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	runner, err := localtelegram.NewRunner(server)
	if err != nil {
		t.Fatalf("NewRunner() error = %v", err)
	}
	storage := telegramstore.NewGotdStorage(runner, nil)
	channel, err := storage.CreateChannel(ctx, 1001, "readonly")
	if err != nil {
		t.Fatalf("CreateChannel() error = %v", err)
	}
	payload := bytes.Repeat([]byte("readonly-history"), 128)
	stored, err := storage.Upload(ctx, telegramstore.UploadRequest{
		UserID: 1001, ChannelID: channel.ID, Name: "history.bin",
		Reader: bytes.NewReader(payload), Size: int64(len(payload)), Threads: 2,
	})
	if err != nil {
		t.Fatalf("Upload() error = %v", err)
	}
	pending := filepath.Join(root, "uploads", "999999")
	if err := os.MkdirAll(pending, 0o700); err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(root, "state.json")
	fixed := time.Unix(1000, 0)
	if err := os.Chtimes(statePath, fixed, fixed); err != nil {
		t.Fatal(err)
	}

	readOnly, err := localtelegram.OpenReadOnly(root)
	if err != nil {
		t.Fatalf("OpenReadOnly() error = %v", err)
	}
	if _, err := os.Stat(pending); err != nil {
		t.Fatalf("read-only open removed pending upload: %v", err)
	}
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(fixed) {
		t.Fatalf("read-only open rewrote state: mtime = %v, want %v", info.ModTime(), fixed)
	}
	readRunner, err := localtelegram.NewRunner(readOnly)
	if err != nil {
		t.Fatal(err)
	}
	readStorage := telegramstore.NewGotdStorage(readRunner, nil)
	page, err := readStorage.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{
		UserID: 1001, ChannelID: channel.ID, Limit: 100,
	})
	if err != nil {
		t.Fatalf("ListDocumentMessages() error = %v", err)
	}
	if len(page.Messages) != 1 || page.Messages[0].ID != stored.MessageID || !page.Exhausted {
		t.Fatalf("history page = %#v", page)
	}
	firstPage, err := readStorage.ListDocumentMessages(ctx, telegramstore.ListDocumentMessagesRequest{
		UserID: 1001, ChannelID: channel.ID, BeforeID: stored.MessageID, Limit: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(firstPage.Messages) != 0 {
		t.Fatalf("history before first message = %#v", firstPage)
	}
	if _, err := os.Stat(statePath); err != nil {
		t.Fatal(err)
	}
	afterInfo, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !afterInfo.ModTime().Equal(fixed) {
		t.Fatalf("read-only history lookup rewrote state: mtime = %v", afterInfo.ModTime())
	}

	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := localtelegram.OpenReadOnly(missing); err == nil {
		t.Fatal("OpenReadOnly(missing) error = nil")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("OpenReadOnly created missing root: err = %v", err)
	}
}

func TestServerSupportsBigFileUpload(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	server, err := localtelegram.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner, err := localtelegram.NewRunner(server)
	if err != nil {
		t.Fatal(err)
	}
	storage := telegramstore.NewGotdStorage(runner, nil)
	channel, err := storage.CreateChannel(ctx, 1001, "big")
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("b"), 11*1024*1024)
	stored, err := storage.Upload(ctx, telegramstore.UploadRequest{
		UserID: 1001, ChannelID: channel.ID, Name: "big.bin",
		Reader: bytes.NewReader(payload), Size: int64(len(payload)), Threads: 4,
	})
	if err != nil {
		t.Fatalf("Upload(big) error = %v", err)
	}
	assertRange(t, storage, stored, int64(len(payload)-2048), 2048, payload[len(payload)-2048:])
}

func assertRange(t *testing.T, storage telegramstore.Storage, part telegramstore.StoredPart, offset, length int64, want []byte) {
	t.Helper()
	reader, err := storage.OpenRange(context.Background(), telegramstore.RangeRequest{
		UserID: 1001, ChannelID: part.ChannelID, MessageID: part.MessageID,
		Offset: offset, Length: length,
	})
	if err != nil {
		t.Fatalf("OpenRange() error = %v", err)
	}
	got, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil {
		t.Fatalf("ReadAll() error = %v", readErr)
	}
	if closeErr != nil {
		t.Fatalf("Close() error = %v", closeErr)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("range mismatch: got %d bytes, want %d", len(got), len(want))
	}
}

// Not parallel: the counters are process-wide.
func TestTelegramRPCMetricsCoverEmulator(t *testing.T) {
	ctx := context.Background()
	server, err := localtelegram.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runner, err := localtelegram.NewRunner(server)
	if err != nil {
		t.Fatal(err)
	}
	storage := telegramstore.NewGotdStorage(runner, nil)
	channel, err := storage.CreateChannel(ctx, 1001, "metrics")
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	stored, err := storage.Upload(ctx, telegramstore.UploadRequest{
		UserID: 1001, ChannelID: channel.ID, Name: "metrics.bin",
		Reader: bytes.NewReader(payload), Size: int64(len(payload)), Threads: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		`teldrive_telegram_rpc_total{method="upload.getFile",outcome="ok"}`:          1,
		`teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="ok"}`: 1,
		`teldrive_telegram_rpc_duration_seconds_count{method="upload.getFile"}`:      1,
		`teldrive_telegram_download_bytes_total`:                                     float64(len(payload)),
	}
	before := scrapeSamples(t)
	assertRange(t, storage, stored, 0, int64(len(payload)), payload)
	after := scrapeSamples(t)
	for name, count := range want {
		if got := after[name] - before[name]; got != count {
			t.Errorf("%s grew by %v, want %v", name, got, count)
		}
	}
}

func scrapeSamples(t *testing.T) map[string]float64 {
	t.Helper()
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	samples := make(map[string]float64)
	for line := range strings.Lines(response.Body.String()) {
		if name, raw, ok := strings.Cut(strings.TrimSpace(line), " "); ok && strings.HasPrefix(name, "teldrive_telegram_") {
			value, err := strconv.ParseFloat(raw, 64)
			if err != nil {
				t.Fatal(err)
			}
			samples[name] = value
		}
	}
	return samples
}
