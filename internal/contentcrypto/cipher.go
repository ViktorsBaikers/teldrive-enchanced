package contentcrypto

import (
	"bytes"
	"context"
	"crypto/aes"
	gocipher "crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"

	"golang.org/x/crypto/nacl/secretbox"
	"golang.org/x/crypto/scrypt"
	"golang.org/x/sync/singleflight"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

const (
	nameCipherBlockSize = aes.BlockSize
	fileMagic           = "TELDRIVE\x00\x00"
	fileMagicSize       = len(fileMagic)
	fileNonceSize       = 24
	fileHeaderSize      = fileMagicSize + fileNonceSize
	FileHeaderSize      = fileHeaderSize
	blockHeaderSize     = secretbox.Overhead
	blockDataSize       = 64 * 1024
	blockSize           = blockHeaderSize + blockDataSize
	BlockDataSize       = blockDataSize
)

var (
	ErrorEncryptedFileTooShort  = error(logging.Reason("file is too short to be encrypted"))
	ErrorEncryptedFileBadHeader = error(logging.Reason("file has truncated block header"))
	ErrorEncryptedBadMagic      = error(logging.Reason("not an encrypted file - bad magic string"))
	ErrorFileClosed             = error(logging.Reason("file already closed"))
	ErrorBadSeek                = error(logging.Reason("seek beyond end of file"))
	ErrorAuthentication         = error(logging.Reason("encrypted block authentication failed"))
)

var (
	fileMagicBytes = []byte(fileMagic)
)

// BlockError names the block that did not decrypt and how many bytes of it arrived.
type BlockError struct {
	Block    int64
	Received int
}

func (e *BlockError) Error() string {
	return fmt.Sprintf("block %d, %d bytes: %s", e.Block, e.Received, ErrorAuthentication)
}

func (e *BlockError) Unwrap() error { return ErrorAuthentication }

// Complete reports that the whole block arrived, given the size of the encrypted content.
func (e *BlockError) Complete(encryptedSize int64) bool {
	return int64(e.Received) == min(blockSize, encryptedSize-int64(fileHeaderSize)-e.Block*blockSize)
}

type ReadSeekCloser interface {
	io.Reader
	io.Seeker
	io.Closer
}

type OpenRangeSeek func(ctx context.Context, offset, limit int64) (io.ReadCloser, error)

func readFill(r io.Reader, buf []byte) (n int, err error) {
	var nn int
	for n < len(buf) && err == nil {
		nn, err = r.Read(buf[n:])
		n += nn
	}
	return n, err
}

type Cipher struct {
	dataKey    [32]byte
	nameKey    [32]byte
	nameTweak  [nameCipherBlockSize]byte
	block      gocipher.Block
	buffers    sync.Pool
	cryptoRand io.Reader
}

const maxCachedKeys = 256

type derivedKey struct {
	dataKey   [32]byte
	nameKey   [32]byte
	nameTweak [nameCipherBlockSize]byte
}

var scryptKey = scrypt.Key

var (
	derivedKeyCacheMu sync.Mutex
	derivedKeyCache   = make(map[[32]byte]derivedKey, maxCachedKeys)
	derivedKeyOrder   = make([][32]byte, 0, maxCachedKeys)
	derivedKeyFlight  singleflight.Group
)

func cachedKey(cacheID [32]byte) (derivedKey, bool) {
	derivedKeyCacheMu.Lock()
	defer derivedKeyCacheMu.Unlock()
	cached, ok := derivedKeyCache[cacheID]
	return cached, ok
}

// deriveKey takes no context, so a cancelled caller cannot fail the callers that share its derivation.
func deriveKey(password, salt string) (derivedKey, error) {
	cacheID := sha256.Sum256([]byte(password + "\x00" + salt))
	if cached, ok := cachedKey(cacheID); ok {
		return cached, nil
	}
	derived, err, _ := derivedKeyFlight.Do(string(cacheID[:]), func() (any, error) {
		// A flight that ended after the check above has filled the cache.
		if cached, ok := cachedKey(cacheID); ok {
			return cached, nil
		}
		return deriveAndCacheKey(cacheID, password, salt)
	})
	if err != nil {
		return derivedKey{}, err
	}
	return derived.(derivedKey), nil
}

func deriveAndCacheKey(cacheID [32]byte, password, salt string) (derivedKey, error) {
	const keySize = len(Cipher{}.dataKey) + len(Cipher{}.nameKey) + len(Cipher{}.nameTweak)
	raw, err := scryptKey([]byte(password), []byte(salt), 16384, 8, 1, keySize)
	if err != nil {
		return derivedKey{}, err
	}
	var derived derivedKey
	copy(derived.dataKey[:], raw)
	copy(derived.nameKey[:], raw[len(derived.dataKey):])
	copy(derived.nameTweak[:], raw[len(derived.dataKey)+len(derived.nameKey):])

	derivedKeyCacheMu.Lock()
	if _, exists := derivedKeyCache[cacheID]; !exists {
		if len(derivedKeyOrder) >= maxCachedKeys {
			delete(derivedKeyCache, derivedKeyOrder[0])
			derivedKeyOrder = derivedKeyOrder[1:]
		}
		derivedKeyCache[cacheID] = derived
		derivedKeyOrder = append(derivedKeyOrder, cacheID)
	}
	derivedKeyCacheMu.Unlock()
	return derived, nil
}

func NewCipher(password, salt string) (*Cipher, error) {
	return NewCipherWithRand(password, salt, rand.Reader)
}

// NewCipherWithRand creates a compatible TelDrive cipher using the supplied
// entropy source. Production callers should use NewCipher; the explicit source
// makes compatibility tests deterministic without weakening production nonce generation.
func NewCipherWithRand(password, salt string, random io.Reader) (*Cipher, error) {
	if random == nil {
		return nil, errors.New("random source is required")
	}
	c := &Cipher{
		cryptoRand: random,
	}
	c.buffers.New = func() any {
		return new([blockSize]byte)
	}
	err := c.Key(password, salt)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Cipher) Key(password, salt string) (err error) {
	derived, err := deriveKey(password, salt)
	if err != nil {
		return err
	}
	c.dataKey = derived.dataKey
	c.nameKey = derived.nameKey
	c.nameTweak = derived.nameTweak

	c.block, err = aes.NewCipher(c.nameKey[:])
	return err
}

func (c *Cipher) getBlock() *[blockSize]byte {
	return c.buffers.Get().(*[blockSize]byte)
}

func (c *Cipher) putBlock(buf *[blockSize]byte) {
	c.buffers.Put(buf)
}

type nonce [fileNonceSize]byte

func (n *nonce) pointer() *[fileNonceSize]byte {
	return (*[fileNonceSize]byte)(n)
}

func (n *nonce) fromReader(in io.Reader) error {
	read, err := readFill(in, (*n)[:])
	if read != fileNonceSize {
		return fmt.Errorf("short read of nonce: %w", err)
	}
	return nil
}

func (n *nonce) fromBuf(buf []byte) error {
	read := copy((*n)[:], buf)

	if read != fileNonceSize {
		return errors.New("buffer to short to read nonce")
	}
	return nil
}

func (n *nonce) carry(i int) {
	for ; i < len(*n); i++ {
		digit := (*n)[i]
		newDigit := digit + 1
		(*n)[i] = newDigit
		if newDigit >= digit {
			// exit if no carry
			break
		}
	}
}

func (n *nonce) increment() {
	n.carry(0)
}

func (n *nonce) add(x uint64) {
	carry := uint16(0)
	for i := range 8 {
		digit := (*n)[i]
		xDigit := byte(x)
		x >>= 8
		carry += uint16(digit) + uint16(xDigit)
		(*n)[i] = byte(carry)
		carry >>= 8
	}
	if carry != 0 {
		n.carry(8)
	}
}

type encrypter struct {
	mu       sync.Mutex
	in       io.Reader
	c        *Cipher
	nonce    nonce
	buf      *[blockSize]byte
	readBuf  *[blockSize]byte
	bufIndex int
	bufSize  int
	err      error
}

func (c *Cipher) newEncrypter(in io.Reader, nonce *nonce) (*encrypter, error) {
	fh := &encrypter{
		in:      in,
		c:       c,
		buf:     c.getBlock(),
		readBuf: c.getBlock(),
		bufSize: fileHeaderSize,
	}

	if nonce != nil {
		fh.nonce = *nonce
	} else {
		err := fh.nonce.fromReader(c.cryptoRand)
		if err != nil {
			return nil, err
		}
	}

	copy((*fh.buf)[:], fileMagicBytes)

	copy((*fh.buf)[fileMagicSize:], fh.nonce[:])
	return fh, nil
}

func (fh *encrypter) Read(p []byte) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.err != nil {
		return 0, fh.err
	}
	if fh.bufIndex >= fh.bufSize {

		readBuf := (*fh.readBuf)[:blockDataSize]
		n, err = readFill(fh.in, readBuf)
		if n == 0 {
			return fh.finish(err)
		}

		secretbox.Seal((*fh.buf)[:0], readBuf[:n], fh.nonce.pointer(), &fh.c.dataKey)
		fh.bufIndex = 0
		fh.bufSize = blockHeaderSize + n
		fh.nonce.increment()
	}
	n = copy(p, (*fh.buf)[fh.bufIndex:fh.bufSize])
	fh.bufIndex += n
	return n, nil
}

func (fh *encrypter) finish(err error) (int, error) {
	if fh.err != nil {
		return 0, fh.err
	}
	fh.err = err
	fh.c.putBlock(fh.buf)
	fh.buf = nil
	fh.c.putBlock(fh.readBuf)
	fh.readBuf = nil
	return 0, err
}

func (fh *encrypter) Close() error {
	return nil
}

func (c *Cipher) EncryptData(in io.Reader) (io.ReadCloser, error) {
	return c.newEncrypter(in, nil)
}

type decrypter struct {
	mu           sync.Mutex
	rc           io.ReadCloser
	nonce        nonce
	initialNonce nonce
	block        int64 // that comes next
	c            *Cipher
	buf          *[blockSize]byte
	readBuf      *[blockSize]byte
	bufIndex     int
	bufSize      int
	err          error
	limit        int64
	open         OpenRangeSeek
	ctx          context.Context
}

func (c *Cipher) newDecrypter(rc io.ReadCloser) (*decrypter, error) {
	fh := &decrypter{
		rc:      rc,
		c:       c,
		buf:     c.getBlock(),
		readBuf: c.getBlock(),
		limit:   -1,
	}

	readBuf := (*fh.readBuf)[:fileHeaderSize]
	n, err := readFill(fh.rc, readBuf)
	if n < fileHeaderSize && err == io.EOF {

		return nil, fh.finishAndClose(ErrorEncryptedFileTooShort)
	} else if err != io.EOF && err != nil {
		return nil, fh.finishAndClose(err)
	}

	if !bytes.Equal(readBuf[:fileMagicSize], fileMagicBytes) {
		return nil, fh.finishAndClose(ErrorEncryptedBadMagic)
	}

	err = fh.nonce.fromBuf(readBuf[fileMagicSize:])
	if err != nil {
		return nil, fh.finishAndClose(err)
	}
	fh.initialNonce = fh.nonce
	return fh, nil
}

func (c *Cipher) newDecrypterKnownHeader(ctx context.Context, open OpenRangeSeek, offset, limit int64, header *[FileHeaderSize]byte) (*decrypter, error) {
	if !bytes.Equal(header[:fileMagicSize], fileMagicBytes) {
		return nil, ErrorEncryptedBadMagic
	}
	fh := &decrypter{c: c, buf: c.getBlock(), readBuf: c.getBlock(), open: open, ctx: ctx}
	copy(fh.initialNonce[:], header[fileMagicSize:])
	// RangeSeek authenticates the first block, so a stale header fails here and not in a later Read.
	if _, err := fh.RangeSeek(ctx, offset, io.SeekStart, limit); err != nil {
		fh.Close()
		return nil, err
	}
	return fh, nil
}

func (c *Cipher) newDecrypterSeek(ctx context.Context, open OpenRangeSeek, offset, limit int64) (fh *decrypter, err error) {
	var rc io.ReadCloser
	doRangeSeek := false
	setLimit := false

	if offset == 0 && limit < 0 {

		rc, err = open(ctx, 0, -1)
	} else if offset == 0 {

		_, underlyingLimit, _, _ := calculateUnderlying(offset, limit)
		rc, err = open(ctx, 0, int64(fileHeaderSize)+underlyingLimit)
		setLimit = true
	} else {

		rc, err = open(ctx, 0, int64(fileHeaderSize))
		doRangeSeek = true
	}
	if err != nil {
		return nil, err
	}

	fh, err = c.newDecrypter(rc)
	if err != nil {
		return nil, err
	}
	fh.open = open
	fh.ctx = ctx
	if doRangeSeek {
		_, err = fh.RangeSeek(ctx, offset, io.SeekStart, limit)
		if err != nil {
			fh.Close()
			return nil, err
		}
	}
	if setLimit {
		fh.limit = limit
	}
	return fh, nil
}

func (fh *decrypter) fillBuffer() (err error) {

	readBuf := fh.readBuf
	n, err := readFill(fh.rc, (*readBuf)[:])
	if n == 0 {
		return err
	}

	if n <= blockHeaderSize {
		if err != nil && err != io.EOF {
			return err
		}
		return ErrorEncryptedFileBadHeader
	}

	_, ok := secretbox.Open((*fh.buf)[:0], (*readBuf)[:n], fh.nonce.pointer(), &fh.c.dataKey)
	if !ok {
		for i := range (*fh.buf)[:n] {
			(*fh.buf)[i] = 0
		}
		// A cut block cannot authenticate; the read error is the cause.
		if n < len(readBuf) && err != nil && err != io.EOF {
			return err
		}
		return &BlockError{Block: fh.block, Received: n}
	}
	fh.bufIndex = 0
	fh.bufSize = n - blockHeaderSize
	fh.nonce.increment()
	fh.block++
	return nil
}

func (fh *decrypter) Read(p []byte) (n int, err error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.err != nil {
		return 0, fh.err
	}
	if fh.bufIndex >= fh.bufSize {
		err = fh.fillBuffer()
		if err != nil {
			return 0, fh.finish(err)
		}
	}
	toCopy := fh.bufSize - fh.bufIndex
	if fh.limit >= 0 && fh.limit < int64(toCopy) {
		toCopy = int(fh.limit)
	}
	n = copy(p, (*fh.buf)[fh.bufIndex:fh.bufIndex+toCopy])
	fh.bufIndex += n
	if fh.limit >= 0 {
		fh.limit -= int64(n)
		if fh.limit == 0 {
			return n, fh.finish(io.EOF)
		}
	}
	return n, nil
}

func calculateUnderlying(offset, limit int64) (underlyingOffset, underlyingLimit, discard, blocks int64) {

	blocks, discard = offset/blockDataSize, offset%blockDataSize

	underlyingOffset = int64(fileHeaderSize) + blocks*(blockHeaderSize+blockDataSize)

	underlyingLimit = int64(-1)
	if limit >= 0 {

		bytesToRead := limit - (blockDataSize - discard)

		blocksToRead := int64(1)

		if bytesToRead > 0 {

			extraBlocksToRead, endBytes := bytesToRead/blockDataSize, bytesToRead%blockDataSize
			if endBytes != 0 {

				extraBlocksToRead++
			}
			blocksToRead += extraBlocksToRead
		}

		underlyingLimit = blocksToRead * (blockHeaderSize + blockDataSize)
	}
	return
}

func (fh *decrypter) RangeSeek(ctx context.Context, offset int64, whence int, limit int64) (int64, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.open == nil {
		return 0, fh.finish(errors.New("can't seek - not initialised with newDecrypterSeek"))
	}
	if whence != io.SeekStart {
		return 0, fh.finish(errors.New("can only seek from the start"))
	}

	if fh.err == io.EOF {
		fh.unFinish()
	} else if fh.err != nil {
		return 0, fh.err
	}

	underlyingOffset, underlyingLimit, discard, blocks := calculateUnderlying(offset, limit)

	fh.nonce = fh.initialNonce
	fh.nonce.add(uint64(blocks))
	fh.block = blocks

	rc, err := fh.open(ctx, underlyingOffset, underlyingLimit)
	if err != nil {
		return 0, fh.finish(fmt.Errorf("couldn't reopen file with offset and limit: %w", err))
	}

	previous := fh.rc
	fh.rc = rc
	if previous != nil {
		_ = previous.Close()
	}

	err = fh.fillBuffer()
	if err != nil {
		return 0, fh.finish(err)
	}

	if int(discard) > fh.bufSize {
		return 0, fh.finish(ErrorBadSeek)
	}
	fh.bufIndex = int(discard)

	fh.limit = limit

	return offset, nil
}

func (fh *decrypter) Seek(offset int64, whence int) (int64, error) {
	ctx := fh.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return fh.RangeSeek(ctx, offset, whence, -1)
}

func (fh *decrypter) finish(err error) error {
	if fh.err != nil {
		return fh.err
	}
	fh.err = err
	fh.c.putBlock(fh.buf)
	fh.buf = nil
	fh.c.putBlock(fh.readBuf)
	fh.readBuf = nil
	return err
}

func (fh *decrypter) unFinish() {

	fh.err = nil

	fh.buf = fh.c.getBlock()
	fh.readBuf = fh.c.getBlock()

	fh.bufIndex = 0
	fh.bufSize = 0
}

func (fh *decrypter) Close() error {
	fh.mu.Lock()
	defer fh.mu.Unlock()

	if fh.err == ErrorFileClosed {
		return fh.err
	}

	if fh.err == nil {
		fh.finish(io.EOF)
	}

	fh.err = ErrorFileClosed
	if fh.rc == nil {
		return nil
	}
	return fh.rc.Close()
}

func (fh *decrypter) finishAndClose(err error) error {
	fh.finish(err)
	fh.Close()
	return err
}

func (c *Cipher) DecryptData(rc io.ReadCloser) (io.ReadCloser, error) {
	out, err := c.newDecrypter(rc)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *Cipher) DecryptDataSeek(ctx context.Context, open OpenRangeSeek, offset, limit int64) (ReadSeekCloser, error) {
	out, err := c.newDecrypterSeek(ctx, open, offset, limit)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DecryptDataSeekHeader is DecryptDataSeek for a caller that keeps the header of the file. With
// known it uses *header and opens only the data range; without, it reads the header and fills *header.
// A header of other content fails with ErrorEncryptedBadMagic or ErrorAuthentication.
func (c *Cipher) DecryptDataSeekHeader(ctx context.Context, open OpenRangeSeek, offset, limit int64, header *[FileHeaderSize]byte, known bool) (io.ReadCloser, error) {
	if known {
		out, err := c.newDecrypterKnownHeader(ctx, open, offset, limit, header)
		if err != nil {
			return nil, err
		}
		return out, nil
	}
	out, err := c.newDecrypterSeek(ctx, open, offset, limit)
	if err != nil {
		return nil, err
	}
	copy(header[:], fileMagicBytes)
	copy(header[fileMagicSize:], out.initialNonce[:])
	return out, nil
}

func EncryptedSize(size int64) int64 {
	blocks, residue := size/blockDataSize, size%blockDataSize
	encryptedSize := int64(fileHeaderSize) + blocks*(blockHeaderSize+blockDataSize)
	if residue != 0 {
		encryptedSize += blockHeaderSize + residue
	}
	return encryptedSize
}

func DecryptedSize(size int64) (int64, error) {
	size -= int64(fileHeaderSize)
	if size < 0 {
		return 0, ErrorEncryptedFileTooShort
	}
	blocks, residue := size/blockSize, size%blockSize
	decryptedSize := blocks * blockDataSize
	if residue != 0 {
		residue -= blockHeaderSize
		if residue <= 0 {
			return 0, ErrorEncryptedFileBadHeader
		}
	}
	decryptedSize += residue
	return decryptedSize, nil
}
