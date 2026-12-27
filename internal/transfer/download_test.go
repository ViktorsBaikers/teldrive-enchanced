package transfer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func TestPlanSegments(t *testing.T) {
	t.Parallel()
	parts := []*sqlcgen.FilePart{
		{PartNo: 1, ChannelID: 1, MessageID: 11, PlainSize: pgtype.Int8{Int64: 4, Valid: true}, StoredSize: pgtype.Int8{Int64: 4, Valid: true}},
		{PartNo: 2, ChannelID: 1, MessageID: 12, PlainSize: pgtype.Int8{Int64: 4, Valid: true}, StoredSize: pgtype.Int8{Int64: 4, Valid: true}},
		{PartNo: 3, ChannelID: 1, MessageID: 13, PlainSize: pgtype.Int8{Int64: 2, Valid: true}, StoredSize: pgtype.Int8{Int64: 2, Valid: true}},
	}

	segments, length, err := planSegments(parts, 10, 3, 5)
	if err != nil {
		t.Fatalf("planSegments() error = %v", err)
	}
	if length != 5 || len(segments) != 2 {
		t.Fatalf("segments = %#v, length=%d", segments, length)
	}
	if segments[0].part.PartNo != 1 || segments[0].offset != 3 || segments[0].length != 1 {
		t.Fatalf("first segment = %#v", segments[0])
	}
	if segments[1].part.PartNo != 2 || segments[1].offset != 0 || segments[1].length != 4 {
		t.Fatalf("second segment = %#v", segments[1])
	}

	segments, length, err = planSegments(parts, 10, 8, -1)
	if err != nil || length != 2 || len(segments) != 1 || segments[0].part.PartNo != 3 {
		t.Fatalf("tail range = %#v, %d, %v", segments, length, err)
	}

	segments, length, err = planSegments(parts, 10, 10, -1)
	if err != nil || length != 0 || len(segments) != 0 {
		t.Fatalf("empty end range = %#v, %d, %v", segments, length, err)
	}
}

func TestPlanSegmentsRejectsInvalidLayouts(t *testing.T) {
	t.Parallel()
	valid := []*sqlcgen.FilePart{{PartNo: 1, ChannelID: 1, MessageID: 1, PlainSize: pgtype.Int8{Int64: 1, Valid: true}, StoredSize: pgtype.Int8{Int64: 1, Valid: true}}}
	if _, _, err := planSegments(valid, 1, 2, -1); !errors.Is(err, ErrRangeNotSatisfiable) {
		t.Fatalf("offset error = %v", err)
	}
	if _, _, err := planSegments(nil, 1, 0, -1); !errors.Is(err, ErrCorruptPartLayout) {
		t.Fatalf("missing parts error = %v", err)
	}
	badOrder := []*sqlcgen.FilePart{{PartNo: 2, ChannelID: 1, MessageID: 1, PlainSize: pgtype.Int8{Int64: 1, Valid: true}, StoredSize: pgtype.Int8{Int64: 1, Valid: true}}}
	if _, _, err := planSegments(badOrder, 1, 0, -1); !errors.Is(err, ErrCorruptPartLayout) {
		t.Fatalf("order error = %v", err)
	}
	badStored := []*sqlcgen.FilePart{{PartNo: 1, ChannelID: 1, MessageID: 1, PlainSize: pgtype.Int8{Int64: 1, Valid: true}, StoredSize: pgtype.Int8{Int64: 0, Valid: true}, Salt: pgtype.Text{}}}
	if _, _, err := planSegments(badStored, 1, 0, -1); !errors.Is(err, ErrCorruptPartLayout) {
		t.Fatalf("stored size error = %v", err)
	}
}

func TestPlanSegmentsEmptyFile(t *testing.T) {
	t.Parallel()
	segments, length, err := planSegments(nil, 0, 0, -1)
	if err != nil || length != 0 || len(segments) != 0 {
		t.Fatalf("empty file = %#v, %d, %v", segments, length, err)
	}
}

func TestDownloadReaderSeekAndConcurrentReadAt(t *testing.T) {
	fileID := uuid.New()
	catalog := &downloadCatalog{
		file: &sqlcgen.File{
			ID:         pgtype.UUID{Bytes: fileID, Valid: true},
			UserID:     7,
			Name:       "file.bin",
			Kind:       sqlcgen.FileKindFile,
			Size:       pgtype.Int8{Int64: 10, Valid: true},
			Encryption: false,
			Status:     sqlcgen.FileStatusActive,
		},
		parts: []*sqlcgen.FilePart{
			{PartNo: 1, ChannelID: 11, MessageID: 101, PlainSize: pgtype.Int8{Int64: 4, Valid: true}, StoredSize: pgtype.Int8{Int64: 4, Valid: true}},
			{PartNo: 2, ChannelID: 11, MessageID: 102, PlainSize: pgtype.Int8{Int64: 4, Valid: true}, StoredSize: pgtype.Int8{Int64: 4, Valid: true}},
			{PartNo: 3, ChannelID: 11, MessageID: 103, PlainSize: pgtype.Int8{Int64: 2, Valid: true}, StoredSize: pgtype.Int8{Int64: 2, Valid: true}},
		},
	}
	storage := &downloadStorage{data: map[int64][]byte{
		101: []byte("abcd"),
		102: []byte("efgh"),
		103: []byte("ij"),
	}}
	download, err := NewDownloader(catalog, storage, nil).Open(context.Background(), DownloadRequest{
		UserID: 7,
		FileID: fileID,
		Offset: 2,
		Length: 6,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer download.Reader.Close()

	if pos, err := download.Reader.Seek(1, io.SeekStart); err != nil || pos != 1 {
		t.Fatalf("Seek() = %d, %v", pos, err)
	}
	buf := make([]byte, 3)
	if n, err := download.Reader.Read(buf); err != nil || n != 3 || string(buf) != "def" {
		t.Fatalf("Read() = %d, %v, %q", n, err, buf)
	}

	var wg sync.WaitGroup
	for _, tc := range []struct {
		off  int64
		want string
	}{
		{off: 0, want: "cde"},
		{off: 2, want: "efg"},
		{off: 4, want: "gh"},
	} {
		wg.Go(func() {
			got := make([]byte, len(tc.want))
			n, err := download.Reader.ReadAt(got, tc.off)
			if err != nil || n != len(tc.want) || string(got) != tc.want {
				t.Errorf("ReadAt(%d) = %d, %v, %q, want %q", tc.off, n, err, got, tc.want)
			}
		})
	}
	wg.Wait()
}

func TestDownloaderResolvesAndBackfillsMissingPartSizes(t *testing.T) {
	fileID := uuid.New()
	catalog := &downloadCatalog{
		file: &sqlcgen.File{
			ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "legacy.bin",
			Kind: sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: 6, Valid: true},
			Encryption: false, Status: sqlcgen.FileStatusActive,
		},
		parts: []*sqlcgen.FilePart{
			{PartNo: 1, ChannelID: 11, MessageID: 101},
			{PartNo: 2, ChannelID: 11, MessageID: 102},
		},
	}
	storage := &downloadStorage{data: map[int64][]byte{101: []byte("abcd"), 102: []byte("ef")}}

	download, err := NewDownloader(catalog, storage, nil).Open(context.Background(), DownloadRequest{
		UserID: 7, FileID: fileID, Length: -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer download.Reader.Close()
	got, err := io.ReadAll(download.Reader)
	if err != nil || string(got) != "abcdef" {
		t.Fatalf("ReadAll() = %q, %v", got, err)
	}
	if storage.metadataCalls != 2 {
		t.Fatalf("metadata calls = %d, want 2", storage.metadataCalls)
	}
	if len(catalog.backfills) != 2 {
		t.Fatalf("backfills = %d, want 2", len(catalog.backfills))
	}

	if _, err := NewDownloader(catalog, storage, nil).Open(context.Background(), DownloadRequest{
		UserID: 7, FileID: fileID, Length: 0,
	}); err != nil {
		t.Fatalf("second Open() error = %v", err)
	}
	if storage.metadataCalls != 2 {
		t.Fatalf("metadata calls after backfill = %d, want 2", storage.metadataCalls)
	}
}

func TestDownloaderReusesOneSessionAcrossReadsAndParts(t *testing.T) {
	fileID := uuid.New()
	first := bytes.Repeat([]byte("a"), 96*1024)
	second := bytes.Repeat([]byte("b"), 96*1024)
	catalog := &downloadCatalog{
		file: &sqlcgen.File{
			ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "reader.epub",
			Kind: sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: int64(len(first) + len(second)), Valid: true},
			Encryption: false, Status: sqlcgen.FileStatusActive,
		},
		parts: []*sqlcgen.FilePart{
			{PartNo: 1, ChannelID: 11, MessageID: 101, PlainSize: pgtype.Int8{Int64: int64(len(first)), Valid: true}, StoredSize: pgtype.Int8{Int64: int64(len(first)), Valid: true}},
			{PartNo: 2, ChannelID: 11, MessageID: 102, PlainSize: pgtype.Int8{Int64: int64(len(second)), Valid: true}, StoredSize: pgtype.Int8{Int64: int64(len(second)), Valid: true}},
		},
	}
	storage := &downloadStorage{data: map[int64][]byte{101: first, 102: second}}
	download, err := NewDownloader(catalog, storage, nil).Open(context.Background(), DownloadRequest{
		UserID: 7, FileID: fileID, Length: -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	got, err := io.ReadAll(download.Reader)
	if err != nil || len(got) != len(first)+len(second) {
		t.Fatalf("ReadAll() = %d bytes, %v", len(got), err)
	}
	if got := storage.sessionOpens.Load(); got != 1 {
		t.Fatalf("download sessions = %d, want 1", got)
	}
	if got := storage.rangeCalls.Load(); got < 2 {
		t.Fatalf("range calls = %d, want multiple reads", got)
	}
	if err := download.Reader.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := storage.sessionCloses.Load(); got != 1 {
		t.Fatalf("closed sessions = %d, want 1", got)
	}
}

func TestDownloadReaderReusesRangeForSmallSequentialReads(t *testing.T) {
	fileID := uuid.New()
	payload := bytes.Repeat([]byte("epub"), 128*1024)
	catalog := &downloadCatalog{
		file: &sqlcgen.File{
			ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "reader.epub",
			Kind: sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: int64(len(payload)), Valid: true},
			Encryption: false, Status: sqlcgen.FileStatusActive,
		},
		parts: []*sqlcgen.FilePart{{
			PartNo: 1, ChannelID: 11, MessageID: 101,
			PlainSize:  pgtype.Int8{Int64: int64(len(payload)), Valid: true},
			StoredSize: pgtype.Int8{Int64: int64(len(payload)), Valid: true},
		}},
	}
	storage := &downloadStorage{data: map[int64][]byte{101: payload}}
	download, err := NewDownloader(catalog, storage, nil).Open(context.Background(), DownloadRequest{
		UserID: 7, FileID: fileID, Length: -1,
	})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer download.Reader.Close()

	got := make([]byte, len(payload))
	for off := 0; off < len(got); off += 32 * 1024 {
		end := min(off+32*1024, len(got))
		n, readErr := io.ReadFull(download.Reader, got[off:end])
		if readErr != nil || n != end-off {
			t.Fatalf("Read(%d) = %d, %v", off, n, readErr)
		}
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("downloaded payload differs")
	}
	if calls := storage.rangeCalls.Load(); calls != 1 {
		t.Fatalf("range calls = %d, want 1", calls)
	}
}

type downloadCatalog struct {
	file      *sqlcgen.File
	parts     []*sqlcgen.FilePart
	backfills []partSizeBackfill
}

type partSizeBackfill struct {
	partNo                int32
	plainSize, storedSize int64
}

func (c *downloadCatalog) Get(context.Context, int64, uuid.UUID) (*sqlcgen.File, error) {
	return c.file, nil
}

func (c *downloadCatalog) Parts(context.Context, int64, uuid.UUID) ([]*sqlcgen.FilePart, error) {
	return c.parts, nil
}

func (c *downloadCatalog) UpdatePartSizes(_ context.Context, _ uuid.UUID, partNo int32, plainSize, storedSize int64) error {
	c.backfills = append(c.backfills, partSizeBackfill{partNo: partNo, plainSize: plainSize, storedSize: storedSize})
	return nil
}

type downloadStorage struct {
	data               map[int64][]byte
	metadataCalls      int
	sessionOpens       atomic.Int32
	sessionCloses      atomic.Int32
	rangeCalls         atomic.Int32
	attachmentSessions atomic.Int32
}

func (s *downloadStorage) OpenDownloadSession(ctx context.Context, _ int64) (telegramstore.DownloadSession, error) {
	s.sessionOpens.Add(1)
	if telegramstore.IsAttachmentDownload(ctx) {
		s.attachmentSessions.Add(1)
	}
	return &downloadStorageSession{storage: s}, nil
}

type downloadStorageSession struct {
	storage *downloadStorage
	closed  bool
}

func (s *downloadStorageSession) Metadata(ctx context.Context, request telegramstore.MetadataRequest) (telegramstore.StoredPart, error) {
	return s.storage.Metadata(ctx, request)
}

func (s *downloadStorageSession) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	s.storage.rangeCalls.Add(1)
	return s.storage.OpenRange(ctx, request)
}

func (s *downloadStorageSession) Close() error {
	if !s.closed {
		s.closed = true
		s.storage.sessionCloses.Add(1)
	}
	return nil
}

func (s *downloadStorage) Upload(context.Context, telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, nil
}

func (s *downloadStorage) Metadata(_ context.Context, request telegramstore.MetadataRequest) (telegramstore.StoredPart, error) {
	s.metadataCalls++
	payload, ok := s.data[request.MessageID]
	if !ok {
		return telegramstore.StoredPart{}, telegramstore.ErrMessageNotFound
	}
	return telegramstore.StoredPart{ChannelID: request.ChannelID, MessageID: request.MessageID, Size: int64(len(payload))}, nil
}

func (s *downloadStorage) OpenRange(_ context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	payload := s.data[request.MessageID]
	end := int64(len(payload))
	if request.Length >= 0 && request.Offset+request.Length < end {
		end = request.Offset + request.Length
	}
	return io.NopCloser(bytes.NewReader(payload[request.Offset:end])), nil
}

func (s *downloadStorage) DeleteMessages(context.Context, int64, int64, []int64) error { return nil }

func (s *downloadStorage) CopyPart(context.Context, int64, int64, int64, int64) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, nil
}

func (s *downloadStorage) CreateChannel(context.Context, int64, string) (telegramstore.Channel, error) {
	return telegramstore.Channel{}, nil
}

func (s *downloadStorage) DeleteChannel(context.Context, int64, int64) error { return nil }

func TestDownloadReaderFailsOnEOFWithoutProgress(t *testing.T) {
	fileID := uuid.New()
	catalog := &downloadCatalog{
		file: &sqlcgen.File{
			ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "film.mkv",
			Kind: sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: 100, Valid: true}, Status: sqlcgen.FileStatusActive,
		},
		parts: []*sqlcgen.FilePart{{
			PartNo: 1, ChannelID: 11, MessageID: 101,
			PlainSize: pgtype.Int8{Int64: 100, Valid: true}, StoredSize: pgtype.Int8{Int64: 100, Valid: true},
		}},
	}
	storage := &deadSessionStorage{}
	download, err := NewDownloader(catalog, storage, nil).Open(context.Background(), DownloadRequest{UserID: 7, FileID: fileID, Length: -1})
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	defer download.Reader.Close()

	got, err := io.ReadAll(download.Reader)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadAll() error = %v, want io.ErrUnexpectedEOF", err)
	}
	if len(got) != 10 {
		t.Fatalf("read %d bytes, want 10", len(got))
	}
	if opens := storage.opens.Load(); opens != 2 {
		t.Fatalf("range opens = %d, want 2 (one reopen)", opens)
	}
}

// deadSessionStorage serves 10 bytes then EOF; every reopen is a dead session: (0, io.EOF) for ever.
type deadSessionStorage struct {
	downloadStorage
	opens atomic.Int32
}

func (s *deadSessionStorage) OpenDownloadSession(context.Context, int64) (telegramstore.DownloadSession, error) {
	return storageDownloadSession{storage: s}, nil
}

func (s *deadSessionStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	switch s.opens.Add(1) {
	case 1:
		return io.NopCloser(bytes.NewReader(make([]byte, 10))), nil
	case 2, 3, 4:
		return io.NopCloser(bytes.NewReader(nil)), nil
	default:
		return nil, errors.New("reopened for ever")
	}
}

func singlePartFixture(size int64) (*downloadCatalog, DownloadRequest) {
	fileID := uuid.New()
	return &downloadCatalog{
		file: &sqlcgen.File{
			ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "film.mkv",
			Kind: sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: size, Valid: true}, Status: sqlcgen.FileStatusActive,
		},
		parts: []*sqlcgen.FilePart{{
			PartNo: 1, ChannelID: 11, MessageID: 101,
			PlainSize: pgtype.Int8{Int64: size, Valid: true}, StoredSize: pgtype.Int8{Int64: size, Valid: true},
		}},
	}, DownloadRequest{UserID: 7, FileID: fileID, Length: -1}
}

// cutStorage ends its first range after cut bytes with err; later ranges are whole.
type cutStorage struct {
	downloadStorage
	cut   int64
	onCut func()
	err   error
	opens atomic.Int32
}

func (s *cutStorage) OpenDownloadSession(context.Context, int64) (telegramstore.DownloadSession, error) {
	return storageDownloadSession{storage: s}, nil
}

func (s *cutStorage) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	reader, err := s.downloadStorage.OpenRange(ctx, request)
	if err != nil || s.opens.Add(1) > 1 {
		return reader, err
	}
	return io.NopCloser(io.MultiReader(io.LimitReader(reader, s.cut), readerFunc(func([]byte) (int, error) {
		if s.onCut != nil {
			s.onCut()
		}
		return 0, s.err
	}))), nil
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestDownloadReaderDoesNotReopenAfterCancel(t *testing.T) {
	payload := []byte("0123456789abcdefghij")
	for name, cause := range map[string]error{
		"range ends early":         io.EOF,
		"range fails in decrypter": errors.New("failed to authenticate decrypted block"),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			catalog, request := singlePartFixture(int64(len(payload)))
			storage := &cutStorage{downloadStorage: downloadStorage{data: map[int64][]byte{101: payload}}, cut: 10, onCut: cancel, err: cause}
			download, err := NewDownloader(catalog, storage, nil).Open(ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			defer download.Reader.Close()
			got, err := io.ReadAll(download.Reader)
			if err != context.Canceled || !bytes.Equal(got, payload[:10]) {
				t.Fatalf("ReadAll() = %q, %v, want the first 10 bytes and context.Canceled", got, err)
			}
			if n, err := download.Reader.Read(make([]byte, 4)); n != 0 || err != context.Canceled {
				t.Fatalf("Read() after cancel = %d, %v", n, err)
			}
			if n, err := download.Reader.ReadAt(make([]byte, 4), 0); n != 0 || err != context.Canceled {
				t.Fatalf("ReadAt() after cancel = %d, %v", n, err)
			}
			if opens := storage.opens.Load(); opens != 1 {
				t.Fatalf("range opens = %d, want 1", opens)
			}
		})
	}
}

func TestDownloadReaderReopensWhileRequestIsAlive(t *testing.T) {
	payload := []byte("0123456789abcdefghij")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	catalog, request := singlePartFixture(int64(len(payload)))
	storage := &cutStorage{downloadStorage: downloadStorage{data: map[int64][]byte{101: payload}}, cut: 10, err: io.EOF}
	download, err := NewDownloader(catalog, storage, nil).Open(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Reader.Close()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(download.Reader, got); err != nil || !bytes.Equal(got, payload) || storage.opens.Load() != 2 {
		t.Fatalf("ReadFull() = %q, %v after %d opens, want the whole file after 2", got, err, storage.opens.Load())
	}
	cancel()
	if _, err := download.Reader.Read(got); err != io.EOF {
		t.Fatalf("Read() after the last byte = %v, want io.EOF", err)
	}
}

func TestDownloadReaderKeepsInnerDeadline(t *testing.T) {
	inner := fmt.Errorf("download chunk: %w", context.DeadlineExceeded)
	catalog, request := singlePartFixture(20)
	storage := &cutStorage{downloadStorage: downloadStorage{data: map[int64][]byte{101: make([]byte, 20)}}, cut: 10, err: inner}
	download, err := NewDownloader(catalog, storage, nil).Open(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer download.Reader.Close()
	if got, err := io.ReadAll(download.Reader); err != inner || len(got) != 10 {
		t.Fatalf("ReadAll() = %d bytes, %v, want 10 and the inner error", len(got), err)
	}
}

func TestEncryptedSeekHeaderCacheIsPerPart(t *testing.T) {
	const key, salt, partSize, span = "header-cache-key", "shared-salt", 150_001, 100
	cipher, err := contentcrypto.NewCipher(key, salt)
	if err != nil {
		t.Fatal(err)
	}
	plain := make([]byte, 2*partSize)
	for i := range plain {
		plain[i] = byte(i * 7 >> 3)
	}
	encrypt := func(plain []byte) []byte {
		t.Helper()
		encrypted, err := cipher.EncryptData(bytes.NewReader(plain))
		if err != nil {
			t.Fatal(err)
		}
		stored, err := io.ReadAll(encrypted)
		if err != nil {
			t.Fatal(err)
		}
		return stored
	}
	first, second := encrypt(plain[:partSize]), encrypt(plain[partSize:])

	setup := func(headers cache.Cacher) (*downloadStorage, func(offset int64) ([]byte, int32, error)) {
		fileID := uuid.New()
		catalog := &downloadCatalog{file: &sqlcgen.File{
			ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Name: "film.mkv", Encryption: true,
			EncryptionKeyVersion: pgtype.Int4{Int32: 1, Valid: true},
			Kind:                 sqlcgen.FileKindFile, Size: pgtype.Int8{Int64: int64(len(plain)), Valid: true}, Status: sqlcgen.FileStatusActive,
		}}
		for i, stored := range [][]byte{first, second} {
			catalog.parts = append(catalog.parts, &sqlcgen.FilePart{
				PartNo: int32(i + 1), ChannelID: 11, MessageID: int64(101 + i), Salt: pgtype.Text{String: salt, Valid: true},
				PlainSize: pgtype.Int8{Int64: partSize, Valid: true}, StoredSize: pgtype.Int8{Int64: int64(len(stored)), Valid: true},
			})
		}
		storage := &downloadStorage{data: map[int64][]byte{101: first, 102: second}}
		downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: key}).WithHeaderCache(headers)
		return storage, func(offset int64) ([]byte, int32, error) {
			t.Helper()
			before := storage.rangeCalls.Load()
			download, err := downloader.Open(context.Background(), DownloadRequest{UserID: 7, FileID: fileID, Offset: offset, Length: span})
			if err != nil {
				t.Fatal(err)
			}
			defer download.Reader.Close()
			got, err := io.ReadAll(download.Reader)
			return got, storage.rangeCalls.Load() - before, err
		}
	}
	expect := func(t *testing.T, seek func(int64) ([]byte, int32, error), offset int64, want []byte, ranges int32) {
		t.Helper()
		got, opened, err := seek(offset)
		if err != nil || !bytes.Equal(got, want[offset:offset+span]) {
			t.Fatalf("seek to %d: %d bytes differ, error %v", offset, len(got), err)
		}
		if opened != ranges {
			t.Fatalf("seek to %d opened %d ranges, want %d", offset, opened, ranges)
		}
	}
	firstKey := cache.Key("crypto", "header", int64(11), int64(101), salt)

	t.Run("each part reads its own header once", func(t *testing.T) {
		_, seek := setup(cache.NewMemoryCache(1 << 20))
		expect(t, seek, 70_000, plain, 2)
		expect(t, seek, 70_001, plain, 1)
		expect(t, seek, partSize+70_000, plain, 2)
		expect(t, seek, partSize+10, plain, 1)
		expect(t, seek, 140_000, plain, 1)
	})
	t.Run("a read from the start of a part fills the cache", func(t *testing.T) {
		_, seek := setup(cache.NewMemoryCache(1 << 20))
		expect(t, seek, 0, plain, 1)
		expect(t, seek, 70_000, plain, 1)
	})
	t.Run("a bad cached header is replaced", func(t *testing.T) {
		wrongMagic, wrongNonce := [contentcrypto.FileHeaderSize]byte(first), [contentcrypto.FileHeaderSize]byte(second)
		wrongMagic[0] ^= 1
		for _, tc := range []struct {
			name   string
			value  any
			ranges int32
		}{
			{"wrong magic", wrongMagic, 2},
			{"nonce of another part", wrongNonce, 3},
			{"short value", first[:20], 3},
			{"other type", "header", 2},
		} {
			headers := cache.NewMemoryCache(1 << 20)
			if err := headers.Set(context.Background(), firstKey, tc.value, time.Hour); err != nil {
				t.Fatal(err)
			}
			_, seek := setup(headers)
			t.Log(tc.name)
			expect(t, seek, 70_000, plain, tc.ranges)
			expect(t, seek, 70_000, plain, 1)
		}
	})
	t.Run("a replaced part", func(t *testing.T) {
		storage, seek := setup(cache.NewMemoryCache(1 << 20))
		expect(t, seek, 70_000, plain, 2)
		replaced := bytes.Repeat([]byte("new"), partSize)[:partSize]
		storage.data[101] = encrypt(replaced)
		expect(t, seek, 70_000, replaced, 3)
		expect(t, seek, 0, replaced, 1)
		expect(t, seek, 70_000, replaced, 1)
	})
	t.Run("a tampered block still fails", func(t *testing.T) {
		headers := cache.NewMemoryCache(1 << 20)
		storage, seek := setup(headers)
		expect(t, seek, 70_000, plain, 2)
		storage.data[101] = bytes.Clone(first)
		storage.data[101][80_000] ^= 1
		for _, ranges := range []int32{5, 2} { // the first time, two of them read the block again and compare it with another one
			if got, opened, err := seek(70_000); !errors.Is(err, contentcrypto.ErrorAuthentication) || len(got) != 0 || opened != ranges {
				t.Fatalf("got %d bytes from %d ranges, error %v; want ErrorAuthentication from %d", len(got), opened, err, ranges)
			}
		}
		var header [contentcrypto.FileHeaderSize]byte
		if err := headers.Get(context.Background(), firstKey, &header); !errors.Is(err, cache.ErrNotFound) {
			t.Fatalf("the header of a failed part is cached: %v", err)
		}
	})
	t.Run("a failing cache", func(t *testing.T) {
		_, seek := setup(failingCache{})
		expect(t, seek, 70_000, plain, 2)
		expect(t, seek, 70_000, plain, 2)
	})
}

type failingCache struct{}

func (failingCache) Get(context.Context, string, any) error { return errors.New("cache is down") }
func (failingCache) Set(context.Context, string, any, time.Duration) error {
	return errors.New("cache is down")
}
func (failingCache) Delete(context.Context, ...string) error { return errors.New("cache is down") }

// lateLossStorage finds out during the read that the message is gone, as the Telegram reader does.
type lateLossStorage struct{ telegramstore.Storage }

func (lateLossStorage) OpenRange(context.Context, telegramstore.RangeRequest) (io.ReadCloser, error) {
	return io.NopCloser(iotest.ErrReader(telegramstore.ErrMessageNotFound)), nil
}

func TestLostPartIsNamedByTheReadError(t *testing.T) {
	for _, cached := range []bool{false, true} {
		catalog, _, request := cachedDownloadFixture()
		downloader := NewDownloader(catalog, lateLossStorage{}, nil)
		if cached {
			downloader.WithCache(newTestDownloadCache(t, t.TempDir()))
		}
		request.Offset = 5
		download, err := downloader.Open(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		_, readErr := io.ReadAll(download.Reader)
		_, readAtErr := download.Reader.ReadAt(make([]byte, 1), 0)
		_ = download.Reader.Close()
		for name, err := range map[string]error{"Read": readErr, "ReadAt": readAtErr} {
			var part *StoredPartError
			if !errors.As(err, &part) || part.UserID != 7 || part.ChannelID != 11 || part.MessageID != 102 || !errors.Is(err, telegramstore.ErrMessageNotFound) {
				t.Errorf("cached %t, %s: %v does not name the part", cached, name, err)
			}
		}
	}
}

type lossCatalog struct {
	*cachedFileCatalog
	marked []int64
	lost   bool
}

func (c *lossCatalog) MarkPartDamaged(context.Context, int64, int64, int64) error { return nil }

func (c *lossCatalog) MarkPartLost(_ context.Context, channelID, messageID int64, lost bool) error {
	c.marked, c.lost = append(c.marked, channelID, messageID), lost
	return nil
}

type answeringStorage struct {
	telegramstore.Storage
	telegramstore.DocumentMessageLister
	answer map[int64]bool
	err    error
}

func (s answeringStorage) DocumentsExist(context.Context, int64, int64, []int64) (map[int64]bool, error) {
	return s.answer, s.err
}

func TestLostPartIsRecordedOnlyIfTelegramConfirmsIt(t *testing.T) {
	failed := errors.New("flood wait")
	for name, test := range map[string]struct {
		storage answeringStorage
		marked  []int64
		err     error
	}{
		"gone":        {answeringStorage{answer: map[int64]bool{102: false}}, []int64{11, 102}, nil},
		"there again": {answeringStorage{answer: map[int64]bool{102: true}}, []int64{11, 102}, nil},
		"no answer":   {answeringStorage{answer: map[int64]bool{}}, nil, errPartUnanswered},
		"failed":      {answeringStorage{err: failed}, nil, failed},
	} {
		catalog := &lossCatalog{}
		err := NewDownloader(catalog, test.storage, nil).RecordLostPart(t.Context(), &StoredPartError{UserID: 7, ChannelID: 11, MessageID: 102})
		if !errors.Is(err, test.err) || !slices.Equal(catalog.marked, test.marked) || catalog.lost != (name == "gone") {
			t.Errorf("%s: marked %v (lost: %t), %v; want %v, %v", name, catalog.marked, catalog.lost, err, test.marked, test.err)
		}
	}
}

// messageRecorder keeps the requests for ranges.
type messageRecorder struct {
	*downloadStorage
	first    []context.Context
	requests []telegramstore.RangeRequest
}

func (s *messageRecorder) OpenDownloadSession(ctx context.Context, _ int64) (telegramstore.DownloadSession, error) {
	s.first = append(s.first, ctx)
	return storageDownloadSession{storage: s}, nil
}

func (s *messageRecorder) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	s.requests = append(s.requests, request)
	return s.downloadStorage.OpenRange(ctx, request)
}

func TestRangeNamesTheMessagesOfTheFileInItsChannel(t *testing.T) {
	const partSize = 1000
	storage := &messageRecorder{downloadStorage: &downloadStorage{data: map[int64][]byte{}}}
	catalog := &downloadCatalog{file: &sqlcgen.File{
		UserID: 7, Name: "film.mkv", Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive, Size: pgtype.Int8{Int64: 4 * partSize, Valid: true},
	}}
	var want []byte
	for i, place := range [][2]int64{{11, 104}, {12, 101}, {11, 102}, {12, 103}} {
		size := pgtype.Int8{Int64: partSize, Valid: true}
		catalog.parts = append(catalog.parts, &sqlcgen.FilePart{PartNo: int32(i + 1), ChannelID: place[0], MessageID: place[1], PlainSize: size, StoredSize: size})
		storage.data[place[1]] = bytes.Repeat([]byte{byte(i)}, partSize)
		want = append(want, storage.data[place[1]]...)
	}
	download, err := NewDownloader(catalog, storage, nil).Open(t.Context(), DownloadRequest{UserID: 7, FileID: uuid.New(), Offset: partSize + 1, Length: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer download.Reader.Close()
	if got, err := io.ReadAll(download.Reader); err != nil || !bytes.Equal(got, want[partSize+1:]) {
		t.Fatalf("read %d bytes, %v", len(got), err)
	}
	siblings := map[int64][]int64{11: {104, 102}, 12: {101, 103}}
	for _, request := range storage.requests {
		if !slices.Equal(request.Siblings, siblings[request.ChannelID]) {
			t.Errorf("channel %d, message %d: siblings %v, want %v", request.ChannelID, request.MessageID, request.Siblings, siblings[request.ChannelID])
		}
	}
	if want := telegramstore.WithDownloadMessage(t.Context(), 12, 101); fmt.Sprint(storage.first[0]) != fmt.Sprint(want) {
		t.Errorf("session context = %v, want %v", storage.first[0], want)
	}
	if len(storage.requests) != 3 {
		t.Errorf("ranges = %d, want 3", len(storage.requests))
	}
}
