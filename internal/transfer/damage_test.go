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
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	varccache "github.com/tgdrive/varc/cache"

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
	silent        bool    // second sessions do not answer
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

func (s *botSession) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	if s.second && s.storage.silent {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	content := s.storage.data[request.MessageID]
	end := int64(len(content))
	if request.Length >= 0 {
		end = min(end, request.Offset+request.Length)
	}
	content = content[min(request.Offset, end):end]
	if s.storage.answer != nil {
		answer, err := s.storage.answer(s.second, request, content)
		return answer, errors.Join(err, ctx.Err())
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
	// cut damages block 2 and ends the answers for it to one of the sessions early, with the block incomplete.
	cut := func(cutSecond bool) func(*botStorage) {
		return func(s *botStorage) {
			damage(102, 2)(s)
			s.answer = func(second bool, request telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
				if end := int64(stored(2)) + 100 - request.Offset; second == cutSecond && request.MessageID == 102 && end > 0 {
					content = content[:min(end, int64(len(content)))]
				}
				return io.NopCloser(bytes.NewReader(content)), nil
			}
		}
	}
	// readsTheThirdTime damages the first and the last block, the last one only in the first two answers.
	readsTheThirdTime := func(s *botStorage) {
		damage(102, 0)(s)
		var asked bool
		s.answer = func(second bool, request telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
			if at := int64(stored(5)) - request.Offset; request.MessageID == 102 && at >= 0 && at < int64(len(content)) && !(second && asked) {
				asked = asked || second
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
		damaged int64 // offset in the second part; -1 without proof, -2 without a second read
	}{
		"the first answer is not complete":  {cut(false), "the key", second + 2*testBlock, -2},
		"the second answer is not complete": {cut(true), "the key", second + 2*testBlock, -1},
		"the last block is no other block":  {readsTheThirdTime, "the key", second + 5*testBlock, -1},
		"sought":                            {damage(102, 2), "the key", second + 2*testBlock + 5, 2 * testBlock},
		"read from the start of the file":   {damage(102, 2), "the key", 0, 2 * testBlock},
		"first block":                       {damage(102, 0), "the key", second + 10, 0},
		"last block, a short one":           {damage(102, 5), "the key", second + 5*testBlock, 5 * testBlock},
		"the first block is damaged too":    {damage(102, 0, 2), "the key", second + 2*testBlock, 2 * testBlock},
		"no other block decrypts":           {damage(102, 0, 1, 2, 3, 4, 5), "the key", second + 2*testBlock, -1},
		"another key":                       {func(*botStorage) {}, "a wrong key", second + 2*testBlock, -1},
		"another bot gives the right bytes": {firstBotOnly, "the key", second + 2*testBlock, -1},
		"the message ends before the block does": {func(s *botStorage) { s.data[102] = s.data[102][:stored(5)] }, "the key",
			second + 5*testBlock, -2},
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
				if tc.damaged == -1 && storage.seconds != 1 || tc.damaged == -2 && storage.seconds != 0 {
					t.Errorf("%d second reads", storage.seconds)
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
	files.file.Encryption = false
	check(false, ErrCorruptPartLayout)
	if storage.open != 0 {
		t.Errorf("%d sessions stay open", storage.open)
	}
}

func readFrom(ctx context.Context, downloader *Downloader, request DownloadRequest, offset int64) error {
	request.Offset = offset
	download, err := downloader.Open(ctx, request)
	if err != nil {
		return err
	}
	defer download.Reader.Close()
	_, err = io.Copy(io.Discard, download.Reader)
	return err
}

func isDamaged(err error) bool {
	_, ok := errors.AsType[*DamagedBlockError](err)
	return ok
}

func TestOutcomeOfAProofStandsForAMinuteForItsBlock(t *testing.T) {
	for key, damaged := range map[string]bool{"the key": true, "a wrong key": false} {
		synctest.Test(t, func(t *testing.T) {
			catalog, storage, _, request := encryptedFile(t, 4*testBlock, 4*testBlock)
			elsewhere := *catalog.parts[0]
			elsewhere.PartNo, elsewhere.ChannelID = 3, 12
			catalog.parts = append(catalog.parts, &elsewhere)
			catalog.file.Size.Int64 += 4 * testBlock
			for _, message := range []int64{101, 102} {
				for _, block := range []int64{1, 2} {
					storage.data[message][contentcrypto.EncryptedSize(block*testBlock)+20] ^= 1
				}
			}
			downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: key}).WithHeaderCache(cache.NewMemoryCache(1 << 20))
			for i, step := range []struct {
				after   time.Duration
				block   int64
				seconds int
			}{{0, 1, 1}, {0, 1, 1}, {0, 2, 2}, {0, 5, 3}, {0, 9, 4}, {59 * time.Second, 1, 4}, {2 * time.Second, 1, 5}, {0, 2, 6}} {
				time.Sleep(step.after)
				err := readFrom(t.Context(), downloader, request, step.block*testBlock)
				if !errors.Is(err, contentcrypto.ErrorAuthentication) || isDamaged(err) != damaged || storage.seconds != step.seconds {
					t.Errorf("%s, step %d: error %v after %d proofs, want %d", key, i, err, storage.seconds, step.seconds)
				}
			}
		})
	}
}

func TestProofEndsAfterHalfAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, storage, _, request := encryptedFile(t, 4*testBlock)
		storage.data[101][contentcrypto.EncryptedSize(testBlock)+20] ^= 1
		storage.silent = true
		started := time.Now()
		err := readFrom(t.Context(), NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"}), request, testBlock)
		if waited := time.Since(started); !errors.Is(err, contentcrypto.ErrorAuthentication) || isDamaged(err) || waited != 30*time.Second {
			t.Fatalf("error %v after %v", err, waited)
		}
	})
}

func TestReadersOfABlockShareItsProof(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		catalog, storage, _, request := encryptedFile(t, 4*testBlock)
		storage.data[101][contentcrypto.EncryptedSize(testBlock)+20] ^= 1
		storage.answer = func(second bool, _ telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
			if second {
				time.Sleep(time.Second)
			}
			return io.NopCloser(bytes.NewReader(content)), nil
		}
		downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"})
		first, leave := context.WithCancel(t.Context())
		left := make(chan error, 1)
		go func() { left <- readFrom(first, downloader, request, testBlock) }()
		synctest.Wait()
		answers := make(chan error, 49)
		for range cap(answers) {
			go func() { answers <- readFrom(t.Context(), downloader, request, testBlock) }()
		}
		synctest.Wait()
		leave()
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Errorf("the reader that left has the error %v", err)
		}
		for range cap(answers) {
			if err := <-answers; !isDamaged(err) {
				t.Errorf("error = %v, want the proof", err)
			}
		}
		if storage.seconds != 1 || storage.open != 0 {
			t.Errorf("%d proofs, %d open sessions", storage.seconds, storage.open)
		}
	})
}

// sharedFetch gives content and then err, as a fetch that other readers share.
type sharedFetch struct {
	*bytes.Reader
	err error
}

func (r sharedFetch) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		err = r.err
	}
	return n, err
}

func (sharedFetch) Close() error { return nil }

func TestDamageCountsOnlyInWhatIsStillToRead(t *testing.T) {
	const first = 3*testBlock + 100
	catalog, storage, _, request := encryptedFile(t, first, 2*testBlock+100, testBlock)
	storage.data[102][contentcrypto.EncryptedSize(2*testBlock)+20] ^= 1
	downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"})
	const from, to = first + 2*testBlock, first + 2*testBlock + 100
	damage := readFrom(t.Context(), downloader, request, from)
	for _, tc := range []struct {
		start, end int64
		got        int
		damaged    bool
	}{
		{0, to + 10, 0, true}, {from, to, 0, true}, {to - 1, to + 10, 0, true}, {from - 10, from + 1, 10, true},
		{from - 10, from, 0, false}, {0, 10, 0, false}, {to, to + 10, 0, false}, {to - 5, to + 10, 5, false}, {to - 5, to + 10, 4, true},
	} {
		reader := &cachedDownloadReader{
			DownloadReader: sharedFetch{bytes.NewReader(make([]byte, tc.got)), fmt.Errorf("cache reader: %w", damage)},
			diskFailed:     downloader.cacheDiskFailed, origin: func() (DownloadReader, error) { return nil, io.ErrClosedPipe },
			start: tc.start, end: tc.end,
		}
		got, err := io.ReadAll(reader)
		part, named := errors.AsType[*StoredPartError](err)
		if len(got) != tc.got || isDamaged(err) != tc.damaged || !errors.Is(err, contentcrypto.ErrorAuthentication) || !named || part.MessageID != 102 {
			t.Errorf("%d to %d after %d bytes: %v, want damage %t", tc.start, tc.end, tc.got, err, tc.damaged)
		}
	}
}

// The fetch of a damaged block fails while a reader of good blocks behind it waits for the same fetch.
func TestDamageBelongsToTheReadersOfItsBlock(t *testing.T) {
	catalog, storage, _, request := encryptedFile(t, 8*testBlock)
	storage.data[101][contentcrypto.EncryptedSize(2*testBlock)+20] ^= 1
	asked, answer := make(chan struct{}), make(chan struct{})
	var once sync.Once
	storage.answer = func(second bool, _ telegramstore.RangeRequest, content []byte) (io.ReadCloser, error) {
		if second {
			once.Do(func() { close(asked) })
			<-answer
		}
		return io.NopCloser(bytes.NewReader(content)), nil
	}
	options := varccache.DefaultOptions()
	options.LowLevelRetries = 1
	disk, err := varccache.New(t.Context(), t.TempDir(), options)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	downloader := NewDownloader(catalog, storage, StaticKeyProvider{1: "the key"}).WithHeaderCache(cache.NewMemoryCache(1 << 20)).WithCache(disk)
	damaged, good := make(chan error, 1), make(chan error, 1)
	go func() { damaged <- readFrom(t.Context(), downloader, request, 2*testBlock) }()
	<-asked
	go func() { good <- readFrom(t.Context(), downloader, request, 5*testBlock) }()
	time.Sleep(200 * time.Millisecond)
	close(answer)
	if err := <-damaged; !isDamaged(err) {
		t.Errorf("reader of the damaged block: %v", err)
	}
	err = <-good
	if isDamaged(err) {
		t.Errorf("reader of good blocks: %v", err)
	}
}
