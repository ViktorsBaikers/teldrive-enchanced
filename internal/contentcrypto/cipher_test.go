package contentcrypto

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/scrypt"
)

const compatibilityCiphertextHex = "54454c44524956450000000102030405060708090a0b0c0d0e0f1011121314151617c09ad6a7579e2df65e379814cd4fd464c48776cff0caf5195a4016a3f5a43d2199a5ac9caa146a6c72fde00dab47"

func TestCipherMatchesOriginalTelDriveVector(t *testing.T) {
	t.Parallel()

	nonce := []byte{
		0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11,
		12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,
	}
	cipher, err := NewCipherWithRand("compat-password", "compat-salt", bytes.NewReader(nonce))
	if err != nil {
		t.Fatalf("NewCipherWithRand() error = %v", err)
	}
	encrypted, err := cipher.EncryptData(bytes.NewReader([]byte("TelDrive compatibility payload")))
	if err != nil {
		t.Fatalf("EncryptData() error = %v", err)
	}
	got, err := io.ReadAll(encrypted)
	if err != nil {
		t.Fatalf("read encrypted data: %v", err)
	}
	if hex.EncodeToString(got) != compatibilityCiphertextHex {
		t.Fatalf("ciphertext changed:\n got %x\nwant %s", got, compatibilityCiphertextHex)
	}

	decryptCipher, err := NewCipher("compat-password", "compat-salt")
	if err != nil {
		t.Fatalf("NewCipher() error = %v", err)
	}
	decrypted, err := decryptCipher.DecryptData(io.NopCloser(bytes.NewReader(got)))
	if err != nil {
		t.Fatalf("DecryptData() error = %v", err)
	}
	plain, err := io.ReadAll(decrypted)
	if err != nil {
		t.Fatalf("read decrypted data: %v", err)
	}
	if string(plain) != "TelDrive compatibility payload" {
		t.Fatalf("plaintext = %q", plain)
	}
}

func TestCipherRangeDecryptAcrossBlocks(t *testing.T) {
	t.Parallel()

	plain := bytes.Repeat([]byte("0123456789abcdef"), 9000)
	cipher, err := NewCipherWithRand("password", "salt", bytes.NewReader(bytes.Repeat([]byte{7}, fileNonceSize)))
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}

	decryptCipher, err := NewCipher("password", "salt")
	if err != nil {
		t.Fatal(err)
	}
	offset := int64(blockDataSize - 17)
	limit := int64(80)
	rangeReader, err := decryptCipher.DecryptDataSeek(context.Background(), func(_ context.Context, offset, limit int64) (io.ReadCloser, error) {
		end := int64(len(encrypted))
		if limit >= 0 && offset+limit < end {
			end = offset + limit
		}
		return io.NopCloser(bytes.NewReader(encrypted[offset:end])), nil
	}, offset, limit)
	if err != nil {
		t.Fatalf("DecryptDataSeek() error = %v", err)
	}
	decrypted, err := io.ReadAll(rangeReader)
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	if !bytes.Equal(decrypted, plain[offset:offset+limit]) {
		t.Fatalf("range mismatch: got %d bytes", len(decrypted))
	}
}

func TestCipherRejectsTampering(t *testing.T) {
	t.Parallel()

	cipher, err := NewCipherWithRand("password", "salt", bytes.NewReader(bytes.Repeat([]byte{3}, fileNonceSize)))
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader([]byte("authenticated payload")))
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}
	encrypted[len(encrypted)-1] ^= 0xff

	decryptCipher, err := NewCipher("password", "salt")
	if err != nil {
		t.Fatal(err)
	}
	decrypted, err := decryptCipher.DecryptData(io.NopCloser(bytes.NewReader(encrypted)))
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.ReadAll(decrypted)
	if !errors.Is(err, ErrorAuthentication) {
		t.Fatalf("tampered ciphertext error = %v, want ErrorAuthentication", err)
	}
}

func TestEncryptedSizeRoundTrip(t *testing.T) {
	t.Parallel()

	for _, size := range []int64{0, 1, blockDataSize - 1, blockDataSize, blockDataSize + 1, 10*blockDataSize + 123} {
		encrypted := EncryptedSize(size)
		decrypted, err := DecryptedSize(encrypted)
		if err != nil {
			t.Fatalf("DecryptedSize(%d): %v", encrypted, err)
		}
		if decrypted != size {
			t.Fatalf("size %d round trip = %d", size, decrypted)
		}
	}
}

func TestNewCipherWithRandRejectsNilSource(t *testing.T) {
	t.Parallel()
	if _, err := NewCipherWithRand("password", "salt", nil); err == nil {
		t.Fatal("expected nil random source error")
	}
}

func TestDecryptSeekAfterEOFAndClose(t *testing.T) {
	t.Parallel()
	plain := bytes.Repeat([]byte("seekable-content-"), 10000)
	cipher, err := NewCipherWithRand("seek-password", "seek-salt", bytes.NewReader(bytes.Repeat([]byte{8}, fileNonceSize)))
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	if err := encryptedReader.Close(); err != nil {
		t.Fatalf("encrypter Close() error = %v", err)
	}
	encrypted, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}
	decryptCipher, err := NewCipher("seek-password", "seek-salt")
	if err != nil {
		t.Fatal(err)
	}
	open := func(_ context.Context, offset, limit int64) (io.ReadCloser, error) {
		end := int64(len(encrypted))
		if limit >= 0 && offset+limit < end {
			end = offset + limit
		}
		return io.NopCloser(bytes.NewReader(encrypted[offset:end])), nil
	}
	reader, err := decryptCipher.DecryptDataSeek(context.Background(), open, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatalf("initial ReadAll() error = %v", err)
	}
	position, err := reader.Seek(10, io.SeekStart)
	if err != nil || position != 10 {
		t.Fatalf("Seek() = %d, %v", position, err)
	}
	got := make([]byte, 32)
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("ReadFull() error = %v", err)
	}
	if !bytes.Equal(got, plain[10:42]) {
		t.Fatalf("seek content mismatch: %q", got)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if err := reader.Close(); !errors.Is(err, ErrorFileClosed) {
		t.Fatalf("second Close() error = %v", err)
	}
}

func TestDecryptRejectsShortAndBadMagic(t *testing.T) {
	t.Parallel()
	cipher, err := NewCipher("password", "salt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cipher.DecryptData(io.NopCloser(bytes.NewReader([]byte("short")))); !errors.Is(err, ErrorEncryptedFileTooShort) {
		t.Fatalf("short ciphertext error = %v", err)
	}
	badMagic := make([]byte, fileHeaderSize+blockHeaderSize+1)
	if _, err := cipher.DecryptData(io.NopCloser(bytes.NewReader(badMagic))); !errors.Is(err, ErrorEncryptedBadMagic) {
		t.Fatalf("bad magic error = %v", err)
	}
}

func TestDecryptSeekRejectsUnsupportedWhence(t *testing.T) {
	t.Parallel()
	plain := []byte("seek")
	cipher, err := NewCipherWithRand("password", "salt", bytes.NewReader(bytes.Repeat([]byte{2}, fileNonceSize)))
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}
	decryptCipher, _ := NewCipher("password", "salt")
	reader, err := decryptCipher.DecryptDataSeek(context.Background(), func(_ context.Context, offset, limit int64) (io.ReadCloser, error) {
		end := int64(len(encrypted))
		if limit >= 0 && offset+limit < end {
			end = offset + limit
		}
		return io.NopCloser(bytes.NewReader(encrypted[offset:end])), nil
	}, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Seek(0, io.SeekCurrent); err == nil {
		t.Fatal("expected unsupported whence error")
	}
}

func TestDecryptCutBlockReportsTheReadError(t *testing.T) {
	cipher, err := NewCipher("password", "salt")
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader(bytes.Repeat([]byte("x"), 2*blockDataSize)))
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Clone(encrypted)
	tampered[len(tampered)-1] ^= 1
	cut := errors.New("telegram session closed")
	for name, tc := range map[string]struct {
		source []byte
		err    error
		want   error
	}{
		"cut block":                        {encrypted[:len(encrypted)-100], cut, cut},
		"document ends inside a block":     {encrypted[:len(encrypted)-100], io.EOF, ErrorAuthentication},
		"tampered block":                   {tampered, io.EOF, ErrorAuthentication},
		"tampered block with a read error": {tampered, cut, ErrorAuthentication},
	} {
		t.Run(name, func(t *testing.T) {
			plain, err := cipher.DecryptData(io.NopCloser(&dataWithError{tc.source, tc.err}))
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(plain)
			if !errors.Is(err, tc.want) {
				t.Fatalf("ReadAll() error = %v, want %v", err, tc.want)
			}
			if !bytes.Equal(got, bytes.Repeat([]byte("x"), blockDataSize)) {
				t.Fatalf("released %d bytes, want only the %d of the authenticated block", len(got), blockDataSize)
			}
		})
	}
}

// dataWithError returns err together with its last bytes, as io.Reader allows.
type dataWithError struct {
	data []byte
	err  error
}

func (r *dataWithError) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, r.err
	}
	return n, nil
}

// stubScrypt must not be used by a parallel test: the seam is package-wide.
func stubScrypt(t *testing.T, stub func(call int32) error) *atomic.Int32 {
	t.Helper()
	var calls atomic.Int32
	scryptKey = func(password, salt []byte, n, r, p, size int) ([]byte, error) {
		if err := stub(calls.Add(1)); err != nil {
			return nil, err
		}
		return scrypt.Key(password, salt, n, r, p, size)
	}
	t.Cleanup(func() { scryptKey = scrypt.Key })
	return &calls
}

func TestDeriveKeyCoalescesConcurrentMisses(t *testing.T) {
	calls := stubScrypt(t, func(int32) error { time.Sleep(20 * time.Millisecond); return nil })
	salt := rand.Text()
	keys := make([]derivedKey, 16)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range keys {
		wg.Go(func() {
			<-start
			var err error
			if keys[i], err = deriveKey("coalesce-password", salt); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("scrypt calls = %d, want 1", got)
	}
	for _, key := range keys {
		if key != keys[0] || key == (derivedKey{}) {
			t.Fatal("concurrent callers got different keys")
		}
	}
	if other, err := deriveKey("other-password", salt); err != nil || other == keys[0] || calls.Load() != 2 {
		t.Fatalf("another password: same key %v, calls %d, error %v", other == keys[0], calls.Load(), err)
	}
}

func TestDeriveKeyDoesNotCacheErrors(t *testing.T) {
	failure := errors.New("no memory")
	calls := stubScrypt(t, func(call int32) error {
		if call == 1 {
			return failure
		}
		return nil
	})
	salt := rand.Text()
	if _, err := deriveKey("error-password", salt); !errors.Is(err, failure) {
		t.Fatalf("first error = %v", err)
	}
	if _, err := deriveKey("error-password", salt); err != nil || calls.Load() != 2 {
		t.Fatalf("second call: %d scrypt calls, error %v", calls.Load(), err)
	}
}

func TestDecryptSeekWithKnownHeaderSkipsHeaderRange(t *testing.T) {
	plain := bytes.Repeat([]byte("0123456789abcdef"), 9000)
	cipher, err := NewCipher("password", "salt")
	if err != nil {
		t.Fatal(err)
	}
	encryptedReader, err := cipher.EncryptData(bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := io.ReadAll(encryptedReader)
	if err != nil {
		t.Fatal(err)
	}
	opens := 0
	open := func(_ context.Context, offset, limit int64) (io.ReadCloser, error) {
		opens++
		end := int64(len(encrypted))
		if limit >= 0 && offset+limit < end {
			end = offset + limit
		}
		return io.NopCloser(bytes.NewReader(encrypted[offset:end])), nil
	}
	var header [FileHeaderSize]byte
	read := func(offset, limit int64, known bool, wantOpens int) {
		t.Helper()
		opens = 0
		reader, err := cipher.DecryptDataSeekHeader(context.Background(), open, offset, limit, &header, known)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		end := int64(len(plain))
		if limit >= 0 {
			end = offset + limit
		}
		if got, err := io.ReadAll(reader); err != nil || !bytes.Equal(got, plain[offset:end]) {
			t.Fatalf("range %d+%d: %d bytes differ, error %v", offset, limit, len(got), err)
		}
		if opens != wantOpens {
			t.Fatalf("range %d+%d known=%v: %d ranges, want %d", offset, limit, known, opens, wantOpens)
		}
	}

	read(blockDataSize-17, 80, false, 2)
	if !bytes.Equal(header[:], encrypted[:FileHeaderSize]) {
		t.Fatal("the header was not filled")
	}
	read(blockDataSize-17, 80, true, 1)
	read(2*blockDataSize+5, -1, true, 1)
	read(0, 80, true, 1)
	read(0, -1, true, 1)
	header = [FileHeaderSize]byte{}
	read(0, 80, false, 1)
	if !bytes.Equal(header[:], encrypted[:FileHeaderSize]) {
		t.Fatal("the header was not filled from the first range")
	}

	for _, offset := range []int64{0, blockDataSize + 1} {
		wrongNonce := header
		wrongNonce[FileHeaderSize-1] ^= 1
		if _, err := cipher.DecryptDataSeekHeader(context.Background(), open, offset, 80, &wrongNonce, true); !errors.Is(err, ErrorAuthentication) {
			t.Fatalf("wrong nonce at %d: error = %v, want ErrorAuthentication", offset, err)
		}
		wrongMagic := header
		wrongMagic[0] ^= 1
		opens = 0
		if _, err := cipher.DecryptDataSeekHeader(context.Background(), open, offset, 80, &wrongMagic, true); !errors.Is(err, ErrorEncryptedBadMagic) || opens != 0 {
			t.Fatalf("wrong magic at %d: %d ranges, error = %v, want ErrorEncryptedBadMagic", offset, opens, err)
		}
	}
}
