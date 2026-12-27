package transfer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const testBlock = contentcrypto.BlockDataSize

// encryptedFile stores the parts as Teldrive 1 did: each one encrypted for itself, with a salt of its own.
func encryptedFile(t *testing.T, sizes ...int) (*downloadCatalog, *botStorage, []byte, DownloadRequest) {
	t.Helper()
	fileID := uuid.New()
	storage := &botStorage{data: make(map[int64][]byte)}
	catalog := &downloadCatalog{}
	var content []byte
	for i, size := range sizes {
		plain := make([]byte, size)
		for j := range plain {
			plain[j] = byte(j*7 + j/251 + i)
		}
		content = append(content, plain...)
		salt := fmt.Sprintf("salt %d", i)
		cipher, err := contentcrypto.NewCipher("the key", salt)
		if err != nil {
			t.Fatal(err)
		}
		encrypted, err := cipher.EncryptData(bytes.NewReader(plain))
		if err != nil {
			t.Fatal(err)
		}
		stored, err := io.ReadAll(encrypted)
		if err != nil {
			t.Fatal(err)
		}
		storage.data[int64(101+i)] = stored
		catalog.parts = append(catalog.parts, &sqlcgen.FilePart{
			PartNo: int32(i + 1), ChannelID: 11, MessageID: int64(101 + i), Salt: pgtype.Text{String: salt, Valid: true},
			PlainSize: pgtype.Int8{Int64: int64(size), Valid: true}, StoredSize: pgtype.Int8{Int64: int64(len(stored)), Valid: true},
		})
	}
	catalog.file = &sqlcgen.File{
		ID: pgtype.UUID{Bytes: fileID, Valid: true}, UserID: 7, Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive,
		Encryption: true, EncryptionKeyVersion: pgtype.Int4{Int32: 1, Valid: true}, Size: pgtype.Int8{Int64: int64(len(content)), Valid: true},
	}
	return catalog, storage, content, DownloadRequest{UserID: 7, FileID: fileID, Length: -1}
}

// botStorage serves each session as another bot, 1, 2 and so on. second is a session that avoids one.
type botStorage struct {
	telegramstore.Storage
	data   map[int64][]byte
	answer func(second bool, request telegramstore.RangeRequest, content []byte) (io.ReadCloser, error)

	mu            sync.Mutex
	bots          int64
	avoid         []int64 // by the last second read
	seconds, open int
}

func (s *botStorage) OpenDownloadSession(ctx context.Context, _ int64) (telegramstore.DownloadSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bots++
	s.open++
	avoid := telegramstore.AvoidedAccounts(ctx)
	if len(avoid) > 0 {
		s.avoid = avoid
		s.seconds++
	}
	return &botSession{storage: s, bot: s.bots, second: len(avoid) > 0}, nil
}

type botSession struct {
	telegramstore.DownloadSession
	storage *botStorage
	bot     int64
	second  bool
}

func (s *botSession) Accounts() []int64 { return []int64{s.bot} }

func (s *botSession) Close() error {
	s.storage.mu.Lock()
	defer s.storage.mu.Unlock()
	s.storage.open--
	return nil
}

func (s *botSession) OpenRange(_ context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	content := s.storage.data[request.MessageID]
	end := int64(len(content))
	if request.Length >= 0 {
		end = min(end, request.Offset+request.Length)
	}
	content = content[min(request.Offset, end):end]
	if s.storage.answer != nil {
		return s.storage.answer(s.second, request, content)
	}
	return io.NopCloser(bytes.NewReader(content)), nil
}

// The place of a block depends on the sizes of the parts, which Teldrive 1 took from its client.
func TestEveryBlockOfOldFilesReads(t *testing.T) {
	for name, sizes := range map[string][]int{
		"whole blocks":               {4 * testBlock, 4 * testBlock, 4 * testBlock},
		"odd parts, short last one":  {3*testBlock + 1, 3*testBlock + 1, 1},
		"a byte less than blocks":    {3*testBlock - 1, 3*testBlock - 1, testBlock + 17},
		"a part sent again, smaller": {2*testBlock + 4099, 5*testBlock + 7, testBlock, 100},
		"parts within one block":     {1000, 1, testBlock - 1},
	} {
		for _, headers := range []cache.Cacher{nil, cache.NewMemoryCache(1 << 20)} {
			catalog, storage, content, request := encryptedFile(t, sizes...)
			downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"}).WithHeaderCache(headers)
			check := func(offset, length int64) {
				t.Helper()
				request.Offset, request.Length = offset, min(length, int64(len(content))-offset)
				download, err := downloader.Open(t.Context(), request)
				if err != nil {
					t.Fatalf("%s, %d+%d: %v", name, offset, request.Length, err)
				}
				defer download.Reader.Close()
				got, err := io.ReadAll(download.Reader)
				if want := content[offset : offset+request.Length]; err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s: Read %d+%d differs, error %v", name, offset, request.Length, err)
				}
				at := make([]byte, request.Length)
				if _, err := download.Reader.ReadAt(at, 0); err != nil || !bytes.Equal(at, got) {
					t.Fatalf("%s: ReadAt %d+%d differs, error %v", name, offset, request.Length, err)
				}
			}
			check(0, int64(len(content)))
			var start int64
			for _, size := range sizes {
				for block := int64(0); block < int64(size); block += testBlock {
					end := min(block+testBlock, int64(size))
					check(start+block, end-block)
					check(start+block, 1)
					check(start+end-1, 2)
					check(start+(block+end)/2, testBlock)
				}
				start += int64(size)
			}
		}
	}
}

func TestDamagedBlockIsProven(t *testing.T) {
	sizes := []int{3*testBlock + 100, 5*testBlock + 100}
	stored := func(block int) int { return int(contentcrypto.EncryptedSize(int64(block)*testBlock)) + 20 }
	damage := func(message int64, blocks ...int) func(*botStorage) {
		return func(s *botStorage) {
			for _, block := range blocks {
				s.data[message][stored(block)] ^= 1
			}
		}
	}
	firstBotOnly := func(s *botStorage) {
		s.answer = func(second bool, request telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
			if at := int64(stored(2)) - request.Offset; !second && request.MessageID == 102 && at >= 0 && at < int64(len(content)) {
				content = slices.Clone(content)
				content[at] ^= 1
			}
			return io.NopCloser(bytes.NewReader(content)), nil
		}
	}
	second := int64(sizes[0])
	for name, tc := range map[string]struct {
		change  func(*botStorage)
		key     string
		offset  int64
		damaged int64 // offset in the second part; -1 without proof
	}{
		"sought":                            {damage(102, 2), "the key", second + 2*testBlock + 5, 2 * testBlock},
		"read from the start of the file":   {damage(102, 2), "the key", 0, 2 * testBlock},
		"first block":                       {damage(102, 0), "the key", second + 10, 0},
		"last block, a short one":           {damage(102, 5), "the key", second + 5*testBlock, 5 * testBlock},
		"the first block is damaged too":    {damage(102, 0, 2), "the key", second + 2*testBlock, 2 * testBlock},
		"no other block decrypts":           {damage(102, 0, 1, 2, 3, 4, 5), "the key", second + 2*testBlock, -1},
		"another key":                       {func(*botStorage) {}, "a wrong key", second + 2*testBlock, -1},
		"another bot gives the right bytes": {firstBotOnly, "the key", second + 2*testBlock, -1},
		"the message ends before the block does": {func(s *botStorage) { s.data[102] = s.data[102][:stored(5)] }, "the key",
			second + 5*testBlock, -1},
		"no connection for the second read": {func(s *botStorage) {
			damage(102, 2)(s)
			s.answer = func(second bool, _ telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
				if second {
					return nil, telegramstore.ErrClientUnavailable
				}
				return io.NopCloser(bytes.NewReader(content)), nil
			}
		}, "the key", second + 2*testBlock, -1},
	} {
		for _, cached := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, cached %t", name, cached), func(t *testing.T) {
				catalog, storage, content, request := encryptedFile(t, sizes...)
				headers := cache.NewMemoryCache(1 << 20)
				tc.change(storage)
				downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: tc.key}).WithHeaderCache(headers)
				if cached {
					downloader.WithCache(newTestDownloadCache(t, t.TempDir()))
				}
				request.Offset = tc.offset
				download, err := downloader.Open(t.Context(), request)
				if err != nil {
					t.Fatal(err)
				}
				got, err := io.ReadAll(download.Reader)
				_ = download.Reader.Close()
				if !bytes.Equal(got, content[tc.offset:tc.offset+int64(len(got))]) {
					t.Fatal("wrong bytes were delivered")
				}
				if !errors.Is(err, contentcrypto.ErrorAuthentication) && tc.key == "the key" {
					t.Fatalf("error = %v, want ErrorAuthentication", err)
				}
				damaged, ok := errors.AsType[*DamagedBlockError](err)
				if ok != (tc.damaged >= 0) || ok && damaged.Offset != tc.damaged {
					t.Fatalf("error = %v, proof %t, want offset %d", err, ok, tc.damaged)
				}
				if part, named := errors.AsType[*StoredPartError](err); !named || part.PartNo < 1 || ok && (part.PartNo != 2 || part.MessageID != 102) {
					t.Fatalf("the error does not name the part: %v", err)
				}
				storage.mu.Lock()
				defer storage.mu.Unlock()
				if storage.open != 0 {
					t.Errorf("%d sessions stay open", storage.open)
				}
				if ok && (storage.seconds != 1 || len(storage.avoid) != 1 || storage.avoid[0] >= storage.bots) {
					t.Errorf("%d second reads, avoiding %v, want one that avoids the bot before it", storage.seconds, storage.avoid)
				}
			})
		}
	}
}

func TestProofDoesNotTakeAHeaderFromMemory(t *testing.T) {
	catalog, storage, _, request := encryptedFile(t, 3*testBlock)
	storage.data[101][contentcrypto.EncryptedSize(testBlock)+20] ^= 1
	request.Offset, request.Length = testBlock, 10
	for range 2 {
		headers := cache.NewMemoryCache(1 << 20)
		var header [contentcrypto.FileHeaderSize]byte
		copy(header[:], storage.data[101])
		if err := headers.Set(t.Context(), cache.Key("crypto", "header", int64(11), int64(101), "salt 0"), &header, time.Hour); err != nil {
			t.Fatal(err)
		}
		var fresh int
		storage.answer = func(second bool, request telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
			if second && request.Offset == 0 {
				fresh++
			}
			return io.NopCloser(bytes.NewReader(content)), nil
		}
		download, err := NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"}).WithHeaderCache(headers).Open(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.ReadAll(download.Reader)
		_ = download.Reader.Close()
		if _, ok := errors.AsType[*DamagedBlockError](err); !ok || fresh != 1 {
			t.Fatalf("error = %v, %d fresh headers, want 1", err, fresh)
		}
	}
}

type damageCatalog struct {
	*downloadCatalog
	lossCatalog
	damaged []int64
}

func (c *damageCatalog) Get(ctx context.Context, userID int64, id uuid.UUID) (*sqlcgen.File, error) {
	return c.downloadCatalog.Get(ctx, userID, id)
}

func (c *damageCatalog) Parts(ctx context.Context, userID int64, id uuid.UUID) ([]*sqlcgen.FilePart, error) {
	return c.downloadCatalog.Parts(ctx, userID, id)
}

func (c *damageCatalog) MarkPartDamaged(_ context.Context, channelID, messageID, offset int64) error {
	c.damaged = append(c.damaged, channelID, messageID, offset)
	return nil
}

func TestDamagedPartIsRecordedWithItsPlace(t *testing.T) {
	files, storage, _, request := encryptedFile(t, 3*testBlock)
	catalog := &damageCatalog{downloadCatalog: files}
	storage.data[101][contentcrypto.EncryptedSize(testBlock)+20] ^= 1
	downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"})
	download, err := downloader.Open(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(download.Reader)
	_ = download.Reader.Close()
	part, ok := errors.AsType[*StoredPartError](err)
	if !ok {
		t.Fatalf("error = %v", err)
	}
	if err := downloader.RecordLostPart(t.Context(), part); err != nil || !slices.Equal(catalog.damaged, []int64{11, 101, testBlock}) || len(catalog.marked) != 0 {
		t.Fatalf("RecordLostPart() = %v, damaged %v, lost %v", err, catalog.damaged, catalog.marked)
	}

	check := func(want bool, wantErr error) {
		t.Helper()
		reads, err := downloader.BlockReads(t.Context(), 7, request.FileID, 1, testBlock)
		if reads != want || !errors.Is(err, wantErr) {
			t.Fatalf("BlockReads() = %t, %v, want %t, %v", reads, err, want, wantErr)
		}
	}
	check(false, nil)
	storage.data[101][contentcrypto.EncryptedSize(testBlock)+20] ^= 1
	storage.answer = func(bool, telegramstore.RangeRequest, []byte) (io.ReadCloser, error) {
		return nil, telegramstore.ErrMessageNotFound
	}
	check(false, telegramstore.ErrMessageNotFound)
	var read int
	storage.answer = func(_ bool, _ telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
		read += len(content)
		return io.NopCloser(bytes.NewReader(content)), nil
	}
	check(true, nil)
	if want := int(contentcrypto.EncryptedSize(testBlock)); read != want {
		t.Errorf("read %d bytes, want the header and one block, %d", read, want)
	}
	if _, err := downloader.BlockReads(t.Context(), 7, request.FileID, 2, 0); err == nil {
		t.Error("a part that does not exist reads")
	}
	if storage.open != 0 {
		t.Errorf("%d sessions stay open", storage.open)
	}
}
