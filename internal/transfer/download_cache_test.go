package transfer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	varccache "github.com/tgdrive/varc/cache"
	"github.com/tgdrive/varc/source"

	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

type cachedFileCatalog struct {
	mu    sync.Mutex
	file  sqlcgen.File
	parts []*sqlcgen.FilePart
	err   error
}

func (c *cachedFileCatalog) Get(_ context.Context, userID int64, fileID uuid.UUID) (*sqlcgen.File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	if userID != c.file.UserID || fileID != uuid.UUID(c.file.ID.Bytes) {
		return nil, ErrInvalidDownload
	}
	file := c.file
	return &file, nil
}

func (c *cachedFileCatalog) Parts(context.Context, int64, uuid.UUID) ([]*sqlcgen.FilePart, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	parts := make([]*sqlcgen.FilePart, len(c.parts))
	for i, part := range c.parts {
		copy := *part
		parts[i] = &copy
	}
	return parts, nil
}

func newTestDownloadCache(t *testing.T, directory string) *varccache.Cache {
	t.Helper()
	options := varccache.DefaultOptions()
	options.ChunkSize, options.ChunkSizeLimit = 4, 4
	options.BufferSize, options.ReadAhead, options.HandleCaching = 0, 0, 0
	options.LowLevelRetries = 1
	cache, err := varccache.New(context.Background(), directory, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	})
	return cache
}

func cachedDownloadFixture() (*cachedFileCatalog, *downloadStorage, DownloadRequest) {
	fileID := uuid.New()
	file := sqlcgen.File{
		ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "file.bin",
		Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive,
		Size: pgtype.Int8{Int64: 10, Valid: true}, Generation: 1,
	}
	parts := []*sqlcgen.FilePart{
		{PartNo: 1, ChannelID: 11, MessageID: 101, PlainSize: pgtype.Int8{Int64: 4, Valid: true}, StoredSize: pgtype.Int8{Int64: 4, Valid: true}},
		{PartNo: 2, ChannelID: 11, MessageID: 102, PlainSize: pgtype.Int8{Int64: 6, Valid: true}, StoredSize: pgtype.Int8{Int64: 6, Valid: true}},
	}
	storage := &downloadStorage{data: map[int64][]byte{101: []byte("abcd"), 102: []byte("efghij"), 103: []byte("ABCDEF")}}
	return &cachedFileCatalog{file: file, parts: parts}, storage, DownloadRequest{UserID: 7, FileID: fileID, Length: -1}
}

func readCachedDownload(t *testing.T, downloader *Downloader, request DownloadRequest, want string) {
	t.Helper()
	download, err := downloader.Open(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(download.Reader)
	closeErr := download.Reader.Close()
	if readErr != nil || closeErr != nil || string(got) != want {
		t.Fatalf("download = %q, read error = %v, close error = %v; want %q", got, readErr, closeErr, want)
	}
}

func TestDownloadCacheReusesRangesAndPersists(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	directory := t.TempDir()
	cache := newTestDownloadCache(t, directory)
	downloader := NewDownloader(catalog, storage, nil).WithCache(cache)
	readCachedDownload(t, downloader, request, "abcdefghij")
	calls := storage.rangeCalls.Load()
	if calls == 0 {
		t.Fatal("cold read did not fetch origin bytes")
	}
	if storage.sessionOpens.Load() != storage.sessionCloses.Load() {
		t.Fatal("cache fetch leaked a Telegram session")
	}
	request.Offset, request.Length = 3, 5
	readCachedDownload(t, downloader, request, "defgh")
	if storage.rangeCalls.Load() != calls {
		t.Fatal("warm overlapping range fetched origin bytes")
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	downloader.WithCache(newTestDownloadCache(t, directory))
	readCachedDownload(t, downloader, request, "defgh")
	if storage.rangeCalls.Load() != calls {
		t.Fatal("persisted cache fetched origin bytes after reopening")
	}
}

func TestAttachmentPolicyReachesOriginWithAndWithoutCache(t *testing.T) {
	for _, cached := range []bool{false, true} {
		for _, attachment := range []bool{false, true} {
			catalog, storage, request := cachedDownloadFixture()
			request.Attachment = attachment
			downloader := NewDownloader(catalog, storage, nil)
			if cached {
				downloader.WithCache(newTestDownloadCache(t, t.TempDir()))
			}
			readCachedDownload(t, downloader, request, "abcdefghij")
			opens := storage.sessionOpens.Load()
			marked := storage.attachmentSessions.Load()
			if opens == 0 || (attachment && marked != opens) || (!attachment && marked != 0) {
				t.Fatalf("cached=%v attachment=%v: origin sessions=%d marked=%d", cached, attachment, opens, marked)
			}
		}
	}
}

func TestDownloadCacheFetchesSparseRanges(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	cache := newTestDownloadCache(t, t.TempDir())
	downloader := NewDownloader(catalog, storage, nil).WithCache(cache)
	request.Offset, request.Length = 4, 2
	readCachedDownload(t, downloader, request, "ef")
	if cached := cache.Stats().CachedBytes; cached < 2 || cached >= 10 {
		t.Fatalf("cached bytes = %d, want only a sparse portion of the file", cached)
	}
}

func TestAttachmentDownloadDoesNotReadOrPopulateDiskCache(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	cache := newTestDownloadCache(t, t.TempDir())
	downloader := NewDownloader(catalog, storage, nil).WithCache(cache)

	request.Attachment = true
	readCachedDownload(t, downloader, request, "abcdefghij")
	if stats := cache.Stats(); stats.CachedBytes != 0 || stats.Items != 0 {
		t.Fatalf("attachment populated disk cache: %+v", stats)
	}
	calls := storage.rangeCalls.Load()

	request.Attachment = false
	readCachedDownload(t, downloader, request, "abcdefghij")
	if storage.rangeCalls.Load() <= calls {
		t.Fatal("stream reused attachment bytes instead of fetching origin")
	}
	calls = storage.rangeCalls.Load()
	readCachedDownload(t, downloader, request, "abcdefghij")
	if storage.rangeCalls.Load() != calls {
		t.Fatal("stream failed to reuse its warm cache")
	}
	cachedBytes := cache.Stats().CachedBytes

	request.Attachment = true
	readCachedDownload(t, downloader, request, "abcdefghij")
	if storage.rangeCalls.Load() <= calls {
		t.Fatal("attachment read warm disk cache instead of origin")
	}
	if cache.Stats().CachedBytes != cachedBytes {
		t.Fatal("attachment changed streaming cache contents")
	}
}

func TestDownloadCacheChecksAccessAndGeneration(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	cache := newTestDownloadCache(t, t.TempDir())
	downloader := NewDownloader(catalog, storage, nil).WithCache(cache)
	readCachedDownload(t, downloader, request, "abcdefghij")
	denied := errors.New("access revoked")
	catalog.mu.Lock()
	catalog.err = denied
	catalog.mu.Unlock()
	if _, err := downloader.Open(context.Background(), request); !errors.Is(err, denied) {
		t.Fatalf("warm cache bypassed authorization: %v", err)
	}
	catalog.mu.Lock()
	catalog.err = nil
	catalog.file.Status = sqlcgen.FileStatusTrashed
	catalog.mu.Unlock()
	if _, err := downloader.Open(context.Background(), request); !errors.Is(err, ErrInvalidDownload) {
		t.Fatalf("warm cache served trashed file: %v", err)
	}
	catalog.mu.Lock()
	catalog.file.Status = sqlcgen.FileStatusActive
	catalog.file.Generation++
	catalog.parts[1].MessageID = 103
	catalog.mu.Unlock()
	readCachedDownload(t, downloader, request, "abcdABCDEF")
	if items := cache.Stats().Items; items != 1 {
		t.Fatalf("generation change created %d cache entries, want one per file ID", items)
	}
	request.UserID++
	if _, err := downloader.Open(context.Background(), request); !errors.Is(err, ErrInvalidDownload) {
		t.Fatalf("warm cache served another owner's file: %v", err)
	}
}

func TestDownloadCacheReaderRangesAndConcurrentReadAt(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	downloader := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, t.TempDir()))
	request.Offset, request.Length = 2, 6
	download, err := downloader.Open(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Reader.Close()
	if pos, err := download.Reader.Seek(2, io.SeekStart); err != nil || pos != 2 {
		t.Fatalf("Seek() = %d, %v", pos, err)
	}
	got, err := io.ReadAll(download.Reader)
	if err != nil || string(got) != "efgh" {
		t.Fatalf("ReadAll() = %q, %v", got, err)
	}
	var wg sync.WaitGroup
	for _, offset := range []int64{0, 1, 3} {
		wg.Go(func() {
			buf := make([]byte, 3)
			n, err := download.Reader.ReadAt(buf, offset)
			if n != 3 || err != nil || string(buf) != "cdefgh"[offset:offset+3] {
				t.Errorf("ReadAt(%d) = %q, %d, %v", offset, buf, n, err)
			}
		})
	}
	wg.Wait()
	for _, tc := range []struct {
		offset, length int64
		want           string
	}{
		{10, -1, ""}, {8, 100, "ij"}, {0, 0, ""},
	} {
		request.Offset, request.Length = tc.offset, tc.length
		readCachedDownload(t, downloader, request, tc.want)
	}
	request.Offset = 11
	if _, err := downloader.Open(context.Background(), request); !errors.Is(err, ErrRangeNotSatisfiable) {
		t.Fatalf("invalid range error = %v", err)
	}
}

func TestDownloadCacheRejectsChangedOrigin(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	downloader := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, t.TempDir()))
	download, err := downloader.Open(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Reader.Close()
	catalog.mu.Lock()
	catalog.file.Generation++
	catalog.mu.Unlock()
	if _, err := io.ReadAll(download.Reader); !errors.Is(err, source.ErrObjectChanged) {
		t.Fatalf("changed origin error = %v", err)
	}
}

func TestDownloadCacheDecryptsAndChecksKeysOnHits(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	keys := StaticKeyProvider{1: "cache-test-key"}
	cipher, err := contentcrypto.NewCipher(keys[1], "test-salt")
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := cipher.EncryptData(bytes.NewBufferString("abcdefghij"))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := io.ReadAll(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	if err := encrypted.Close(); err != nil {
		t.Fatal(err)
	}
	storage.data[101] = payload
	catalog.file.Encryption = true
	catalog.file.EncryptionKeyVersion = pgtype.Int4{Int32: 1, Valid: true}
	catalog.parts = []*sqlcgen.FilePart{{
		PartNo: 1, ChannelID: 11, MessageID: 101,
		PlainSize: pgtype.Int8{Int64: 10, Valid: true}, StoredSize: pgtype.Int8{Int64: int64(len(payload)), Valid: true},
		Salt: pgtype.Text{String: "test-salt", Valid: true},
	}}
	downloader := NewDownloader(catalog, storage, keys).WithCache(newTestDownloadCache(t, t.TempDir()))
	readCachedDownload(t, downloader, request, "abcdefghij")
	calls := storage.rangeCalls.Load()
	readCachedDownload(t, downloader, request, "abcdefghij")
	if storage.rangeCalls.Load() != calls {
		t.Fatal("warm encrypted file fetched origin bytes")
	}
	downloader.keys = StaticKeyProvider{1: "different-key"}
	download, err := downloader.Open(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	_, readErr := io.ReadAll(download.Reader)
	if err := download.Reader.Close(); err != nil {
		t.Fatal(err)
	}
	if readErr == nil {
		t.Fatal("changed encryption key reused previously decrypted cache bytes")
	}
	downloader.keys = StaticKeyProvider{}
	if _, err := downloader.Open(context.Background(), request); !errors.Is(err, ErrEncryptionKey) {
		t.Fatalf("warm cache bypassed missing encryption key: %v", err)
	}
}

func TestDownloadCacheDoesNotKeepACutStreamAsComplete(t *testing.T) {
	payload := []byte("abcdefghij")
	for _, cause := range []error{io.EOF, context.Canceled, context.DeadlineExceeded} {
		catalog, request := singlePartFixture(int64(len(payload)))
		storage := &cutStorage{downloadStorage: downloadStorage{data: map[int64][]byte{101: payload}}, cut: 2, err: cause}
		downloader := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, t.TempDir()))
		for range 2 {
			readCachedDownload(t, downloader, request, string(payload))
		}
	}
}

// shortStorage holds fewer bytes than the catalog says; every range ends there with err.
type shortStorage struct {
	downloadStorage
	document []byte
	err      error
	opens    atomic.Int32
}

func (s *shortStorage) OpenDownloadSession(context.Context, int64) (telegramstore.DownloadSession, error) {
	return storageDownloadSession{storage: s}, nil
}

func (s *shortStorage) OpenRange(_ context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	s.opens.Add(1)
	size := int64(len(s.document))
	start := min(request.Offset, size)
	if end := request.Offset + request.Length; end <= size {
		return io.NopCloser(bytes.NewReader(s.document[start:end])), nil
	}
	return io.NopCloser(io.MultiReader(bytes.NewReader(s.document[start:]), readerFunc(func([]byte) (int, error) { return 0, s.err }))), nil
}

func TestDownloadCacheFailsOnAShortStoredPart(t *testing.T) {
	for name, cause := range map[string]error{"document ends early": io.EOF, "short getFile answer": io.ErrUnexpectedEOF} {
		t.Run(name, func(t *testing.T) {
			catalog, request := singlePartFixture(10)
			storage := &shortStorage{document: []byte("abcdef"), err: cause}
			download, err := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, t.TempDir())).Open(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := io.ReadAll(download.Reader)
				done <- err
			}()
			select {
			case err := <-done:
				_ = download.Reader.Close()
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("ReadAll() error = %v, want io.ErrUnexpectedEOF", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("read still waiting after %d range opens", storage.opens.Load())
			}
			if opens := storage.opens.Load(); opens > 50 {
				t.Fatalf("range opens = %d, want at most 50", opens)
			}
		})
	}
}

// failingSection fails with the error of a full disk once it has given limit bytes.
type failingSection struct {
	*bytes.Reader
	limit  int64
	err    error
	closed *atomic.Int32
}

func (r failingSection) Read(p []byte) (int, error) {
	position, _ := r.Seek(0, io.SeekCurrent)
	if position >= r.limit {
		return 0, r.err
	}
	n, _ := r.Reader.Read(p[:min(int64(len(p)), r.limit-position)])
	if position+int64(n) == r.limit && n < len(p) {
		return n, r.err // a full disk also ends a read in its middle
	}
	return n, nil
}

func (r failingSection) Close() error { r.closed.Add(1); return nil }

func TestDownloadGoesOnWhenTheCacheDiskFills(t *testing.T) {
	const content = "abcdefghij"
	full := map[string]error{
		"write":  fmt.Errorf("vfs reader: %w", &fs.PathError{Op: "write", Path: "/private", Err: syscall.ENOSPC}),
		"rename": &os.LinkError{Op: "rename", Old: "/private", New: "/private", Err: syscall.ENOSPC},
	}
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	for name, cause := range full {
		for _, limit := range []int64{0, 1, 5, int64(len(content)) - 1, int64(len(content))} {
			for _, size := range []int{1, 3, 100} {
				var log bytes.Buffer
				slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
				catalog, storage, request := cachedDownloadFixture()
				downloader := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, t.TempDir()))
				var closed atomic.Int32
				reader := &cachedDownloadReader{
					DownloadReader: failingSection{bytes.NewReader([]byte(content)), limit, cause, &closed},
					diskFailed:     downloader.cacheDiskFailed,
					origin: func() (DownloadReader, error) {
						download, err := downloader.openOrigin(t.Context(), request)
						if err != nil {
							return nil, err
						}
						return download.Reader, nil
					},
				}
				var got []byte
				buffer := make([]byte, size)
				for {
					n, err := reader.Read(buffer)
					got = append(got, buffer[:n]...)
					if err == io.EOF {
						break
					}
					if err != nil || len(got) > len(content) {
						t.Fatalf("%s after %d bytes: %q, %v", name, limit, got, err)
					}
				}
				if err := reader.Close(); err != nil || string(got) != content || closed.Load() != 1 {
					t.Fatalf("%s after %d bytes: %q, close error %v, cache closed %d times", name, limit, got, err, closed.Load())
				}
				// The cache is passed by now, and nothing more is written to the log.
				readCachedDownload(t, downloader, request, content)
				if stats := downloader.cache.Stats(); stats.Items != 0 || !downloader.cacheDiskFailed(cause) {
					t.Fatalf("%s after %d bytes: the failed cache is still in use: %+v", name, limit, stats)
				}
				if lines := strings.Count(log.String(), "msg=download.cache_failed"); lines != 1 || strings.Count(log.String(), "\n") != 1 || strings.Contains(log.String(), "private") {
					t.Fatalf("%s after %d bytes: log %q, want one line without a path", name, limit, log.String())
				}
				if storage.sessionOpens.Load() != storage.sessionCloses.Load() {
					t.Fatal("a Telegram session is left open")
				}
				// After the pause the cache is used again.
				downloader.cachePause.Store(time.Now().UnixNano() - 1)
				readCachedDownload(t, downloader, request, content)
				if downloader.cache.Stats().Items != 1 {
					t.Fatal("the cache is not used again after the pause")
				}
			}
		}
	}
}

func TestDownloadDoesNotMixVersionsWhenTheCacheDiskFills(t *testing.T) {
	catalog, storage, request := cachedDownloadFixture()
	downloader := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, t.TempDir()))
	download, err := downloader.Open(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Reader.Close()
	reader := download.Reader.(*cachedDownloadReader)
	_ = reader.DownloadReader.Close()
	var closed atomic.Int32
	reader.DownloadReader = failingSection{bytes.NewReader([]byte("abcdefghij")), 5, &fs.PathError{Op: "write", Err: syscall.ENOSPC}, &closed}
	catalog.mu.Lock()
	catalog.file.Generation++
	catalog.mu.Unlock()
	if got, err := io.ReadAll(reader); !errors.Is(err, source.ErrObjectChanged) || string(got) != "abcde" {
		t.Fatalf("read %q, %v; want the old bytes and then a failure", got, err)
	}
}

func TestDownloadWithoutUsableCacheDisk(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write everywhere")
	}
	catalog, storage, request := cachedDownloadFixture()
	directory := t.TempDir()
	downloader := NewDownloader(catalog, storage, nil).WithCache(newTestDownloadCache(t, directory))
	allow := func(mode os.FileMode) {
		if err := filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
			if err == nil && entry.IsDir() {
				err = os.Chmod(path, mode)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	allow(0o500)
	t.Cleanup(func() { allow(0o700) })
	request.Offset, request.Length = 2, 5
	readCachedDownload(t, downloader, request, "cdefg")
}
