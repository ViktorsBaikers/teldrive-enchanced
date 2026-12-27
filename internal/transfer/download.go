package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	varccache "github.com/tgdrive/varc/cache"
	"golang.org/x/sync/singleflight"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

var (
	ErrInvalidDownload       = error(logging.Reason("invalid download request"))
	ErrRangeNotSatisfiable   = error(logging.Reason("download range is not satisfiable"))
	ErrCorruptPartLayout     = error(logging.Reason("file part layout is inconsistent"))
	ErrDownloadNotConfigured = error(logging.Reason("download pipeline is not configured"))
)

// FileCatalog is the finalized catalog boundary required by Downloader.
type FileCatalog interface {
	Get(context.Context, int64, uuid.UUID) (*sqlcgen.File, error)
	Parts(context.Context, int64, uuid.UUID) ([]*sqlcgen.FilePart, error)
}

type PartSizeBackfiller interface {
	UpdatePartSizes(context.Context, uuid.UUID, int32, int64, int64) error
}

type PartSizeBatchBackfiller interface {
	UpdatePartSizesMany(context.Context, uuid.UUID, map[int32][2]int64) error
}

type LostPartRecorder interface {
	MarkPartLost(ctx context.Context, channelID, messageID int64, lost bool) error
	MarkPartDamaged(ctx context.Context, channelID, messageID, offset int64) error
}

type Downloader struct {
	catalog FileCatalog
	storage telegramstore.Storage
	keys    KeyProvider
	cache   *varccache.Cache
	headers cache.Cacher
	proofs  singleflight.Group // of damaged blocks
	// cachePause is the time in nanoseconds until which reads pass the cache by.
	cachePause atomic.Int64
}

func NewDownloader(catalog FileCatalog, storage telegramstore.Storage, keys KeyProvider) *Downloader {
	return &Downloader{catalog: catalog, storage: storage, keys: keys}
}

// WithCache configures an application-owned sparse read cache before serving requests.
func (d *Downloader) WithCache(cache *varccache.Cache) *Downloader {
	d.cache = cache
	return d
}

// WithHeaderCache keeps the headers of encrypted parts, so a later seek needs no header range.
func (d *Downloader) WithHeaderCache(headers cache.Cacher) *Downloader {
	d.headers = headers
	return d
}

type DownloadRequest struct {
	Attachment bool
	UserID     int64
	FileID     uuid.UUID
	Offset     int64
	Length     int64 // -1 means through end of file.
}

type Download struct {
	Reader      DownloadReader
	File        *sqlcgen.File
	Offset      int64
	Length      int64
	TotalSize   int64
	ContentType string
	ETag        string
}

type DownloadReader interface {
	io.Reader
	io.ReaderAt
	io.Seeker
	io.Closer
}

// ContentVersion validates encryption access even when a derived image is cached.
// Include the key identity so rotating a key cannot expose stale plaintext.
func (d *Downloader) ContentVersion(ctx context.Context, file *sqlcgen.File) (string, error) {
	version := downloadCacheVersion(file)
	if !file.Encryption {
		return version, nil
	}
	key, err := d.fileKey(ctx, file.UserID, file)
	if err != nil {
		return "", err
	}
	return version + fmt.Sprintf("/%x", sha256.Sum256([]byte(key))), nil
}

func (d *Downloader) Open(ctx context.Context, request DownloadRequest) (*Download, error) {
	if d.catalog == nil || d.storage == nil {
		return nil, ErrDownloadNotConfigured
	}
	if request.UserID <= 0 || request.FileID == uuid.Nil || request.Offset < 0 || request.Length < -1 {
		return nil, ErrInvalidDownload
	}
	if d.cache != nil && !request.Attachment {
		return d.openCached(ctx, request)
	}
	return d.openOrigin(ctx, request)
}

func (d *Downloader) openOrigin(ctx context.Context, request DownloadRequest) (*Download, error) {
	if request.Attachment {
		ctx = telegramstore.WithAttachmentDownload(ctx)
	}
	file, err := d.catalog.Get(ctx, request.UserID, request.FileID)
	if err != nil {
		return nil, err
	}
	if file.Kind != sqlcgen.FileKindFile || file.Status != sqlcgen.FileStatusActive || !file.Size.Valid || file.Size.Int64 < 0 {
		return nil, ErrInvalidDownload
	}
	parts, err := d.catalog.Parts(ctx, request.UserID, request.FileID)
	if err != nil {
		return nil, err
	}
	sessionCtx := ctx
	if segments, _, err := planSegments(parts, file.Size.Int64, request.Offset, request.Length); err == nil && len(segments) > 0 {
		sessionCtx = telegramstore.WithDownloadMessage(ctx, segments[0].part.ChannelID, segments[0].part.MessageID)
	}
	session, err := d.openDownloadSession(sessionCtx, request.UserID)
	if err != nil {
		return nil, err
	}
	keepSession := false
	defer func() {
		if !keepSession {
			_ = session.Close()
		}
	}()
	if err := d.resolveMissingPartSizes(ctx, session, request.UserID, request.FileID, file, parts); err != nil {
		return nil, err
	}
	segments, length, err := planSegments(parts, file.Size.Int64, request.Offset, request.Length)
	if err != nil {
		return nil, err
	}

	contentType := fileContentType(file)
	etag := fileETag(file)
	if length == 0 {
		return &Download{
			Reader: nopDownloadReader{bytes.NewReader(nil)}, File: file, Offset: request.Offset,
			Length: 0, TotalSize: file.Size.Int64, ContentType: contentType, ETag: etag,
		}, nil
	}

	var encryptionKey string
	if file.Encryption {
		encryptionKey, err = d.fileKey(ctx, request.UserID, file)
		if err != nil {
			return nil, err
		}
	}

	messages := make(map[int64][]int64)
	for _, part := range parts {
		messages[part.ChannelID] = append(messages[part.ChannelID], part.MessageID)
	}

	keepSession = true
	return &Download{
		Reader: &downloadReader{
			ctx:          ctx,
			session:      session,
			sessionOwner: true,
			userID:       request.UserID,
			file:         file,
			parts:        segments,
			messages:     messages,
			length:       length,
			key:          encryptionKey,
			headers:      d.headers,
			openSession:  d.openDownloadSession,
			proofs:       &d.proofs,
		}, File: file,
		Offset: request.Offset, Length: length, TotalSize: file.Size.Int64,
		ContentType: contentType, ETag: etag,
	}, nil
}

func (d *Downloader) fileKey(ctx context.Context, userID int64, file *sqlcgen.File) (string, error) {
	if d.keys == nil || !file.EncryptionKeyVersion.Valid {
		return "", ErrEncryptionKey
	}
	key, err := d.keys.Key(ctx, userID, file.EncryptionKeyVersion.Int32)
	if err != nil || key == "" {
		return "", errors.Join(ErrEncryptionKey, err)
	}
	return key, nil
}

// StoredPartError names the stored part that could not be read.
type StoredPartError struct {
	UserID    int64
	ChannelID int64
	MessageID int64
	PartNo    int32
	err       error
}

func partError(userID int64, part *sqlcgen.FilePart, action string, err error) error {
	return &StoredPartError{userID, part.ChannelID, part.MessageID, part.PartNo, fmt.Errorf("%s Telegram part %d (message %d): %w", action, part.PartNo, part.MessageID, err)}
}

func (e *StoredPartError) Error() string { return e.err.Error() }
func (e *StoredPartError) Unwrap() error { return e.err }

var errPartEndedEarly = error(logging.Reason("stored part ended early"))

var errPartUnanswered = error(logging.Reason("Telegram did not say whether the message exists"))

// RecordLostPart marks a part that a read did not find, after the owner's account has asked
// Telegram for it once more: a single answer to one bot is no proof, and neither is no answer.
// It takes an older mark back if the message is there. A damaged block has its proof already.
func (d *Downloader) RecordLostPart(ctx context.Context, part *StoredPartError) error {
	recorder, ok := d.catalog.(LostPartRecorder)
	if damaged, proven := errors.AsType[*DamagedBlockError](part); ok && proven {
		return recorder.MarkPartDamaged(ctx, part.ChannelID, part.MessageID, damaged.Offset)
	}
	lister, listerOK := d.storage.(telegramstore.DocumentMessageLister)
	if !ok || !listerOK {
		return nil
	}
	exist, err := lister.DocumentsExist(ctx, part.UserID, part.ChannelID, []int64{part.MessageID})
	if err != nil {
		return err
	}
	exists, answered := exist[part.MessageID]
	if !answered {
		return errPartUnanswered
	}
	return recorder.MarkPartLost(ctx, part.ChannelID, part.MessageID, !exists)
}

// partReader names the part in the error of a read: the Telegram reader looks its message up only then,
// and a block decrypts only then.
type partReader struct {
	io.ReadCloser
	stream  *downloadReader
	segment downloadSegment
}

func (r partReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if errors.Is(err, telegramstore.ErrMessageNotFound) || errors.Is(err, telegramstore.ErrDocumentNotFound) || errors.Is(err, contentcrypto.ErrorAuthentication) {
		err = partError(r.stream.userID, r.segment.part, "read", r.stream.proveDamage(r.segment, err))
	}
	return n, err
}

func (d *Downloader) resolveMissingPartSizes(ctx context.Context, session telegramstore.DownloadSession, userID int64, fileID uuid.UUID, file *sqlcgen.File, parts []*sqlcgen.FilePart) error {
	backfiller, _ := d.catalog.(PartSizeBackfiller)
	batchBackfiller, _ := d.catalog.(PartSizeBatchBackfiller)
	resolvedSizes := make(map[int32][2]int64)
	for _, part := range parts {
		if part == nil || (part.PlainSize.Valid && part.StoredSize.Valid) {
			continue
		}
		stored, err := session.Metadata(ctx, telegramstore.MetadataRequest{
			UserID: userID, ChannelID: part.ChannelID, MessageID: part.MessageID,
		})
		if err != nil {
			return partError(userID, part, "resolve metadata of", err)
		}
		plainSize := stored.Size
		if file.Encryption {
			plainSize, err = contentcrypto.DecryptedSize(stored.Size)
			if err != nil {
				return fmt.Errorf("derive plaintext size for part %d: %w", part.PartNo, err)
			}
		}
		part.StoredSize.Int64, part.StoredSize.Valid = stored.Size, true
		part.PlainSize.Int64, part.PlainSize.Valid = plainSize, true
		if batchBackfiller != nil {
			resolvedSizes[part.PartNo] = [2]int64{plainSize, stored.Size}
		} else if backfiller != nil {
			if err := backfiller.UpdatePartSizes(ctx, fileID, part.PartNo, plainSize, stored.Size); err != nil {
				return err
			}
		}
	}
	if batchBackfiller != nil && len(resolvedSizes) > 0 {
		if err := batchBackfiller.UpdatePartSizesMany(ctx, fileID, resolvedSizes); err != nil {
			return err
		}
	}
	return nil
}

func (d *Downloader) openDownloadSession(ctx context.Context, userID int64) (telegramstore.DownloadSession, error) {
	if opener, ok := d.storage.(telegramstore.DownloadSessionOpener); ok {
		return opener.OpenDownloadSession(ctx, userID)
	}
	return storageDownloadSession{storage: d.storage, userID: userID}, nil
}

type storageDownloadSession struct {
	storage telegramstore.Storage
	userID  int64
}

func (s storageDownloadSession) Metadata(ctx context.Context, request telegramstore.MetadataRequest) (telegramstore.StoredPart, error) {
	metadata, ok := s.storage.(telegramstore.MetadataReader)
	if !ok {
		return telegramstore.StoredPart{}, ErrDownloadNotConfigured
	}
	return metadata.Metadata(ctx, request)
}

func (s storageDownloadSession) BatchMetadata(ctx context.Context, channelID int64, messageIDs []int64) (map[int64]int64, error) {
	if batchStorage, ok := s.storage.(telegramstore.BatchMetadataStorage); ok {
		return batchStorage.BatchMetadata(ctx, s.userID, channelID, messageIDs)
	}
	return nil, errors.New("batch metadata not supported by storage")
}

func (s storageDownloadSession) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	return s.storage.OpenRange(ctx, request)
}

func (storageDownloadSession) Close() error { return nil }

type downloadSegment struct {
	part   *sqlcgen.FilePart
	start  int64 // of the part in the file
	offset int64
	length int64
}

type downloadReader struct {
	ctx          context.Context
	session      telegramstore.DownloadSession
	sessionOwner bool
	userID       int64
	file         *sqlcgen.File
	parts        []downloadSegment
	messages     map[int64][]int64 // of the whole file, by channel
	length       int64
	key          string
	headers      cache.Cacher
	openSession  func(context.Context, int64) (telegramstore.DownloadSession, error)
	proofs       *singleflight.Group

	mu       sync.Mutex
	pos      int64
	closed   bool
	reader   io.ReadCloser
	cipherMu sync.Mutex
	ciphers  map[string]*contentcrypto.Cipher
}

func (r *downloadReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	read := 0
	for read < len(p) && r.pos < r.length {
		if err := r.ctx.Err(); err != nil {
			return read, err
		}
		opened := false
		if r.reader == nil {
			segment, segmentStart, err := r.segmentAt(r.pos)
			if err != nil {
				return read, err
			}
			segmentOffset := r.pos - segmentStart
			r.reader, err = r.openPartReader(segment, segment.offset+segmentOffset, segment.length-segmentOffset)
			if err != nil {
				return read, r.endErr(err)
			}
			opened = true
		}
		n, err := r.reader.Read(p[read:])
		read += n
		r.pos += int64(n)
		if errors.Is(err, io.EOF) {
			_ = r.reader.Close()
			r.reader = nil
			// A range opened here that ends before r.length without a byte would be reopened for ever.
			if opened && n == 0 {
				return read, r.endErr(io.ErrUnexpectedEOF)
			}
			continue
		}
		if err != nil {
			return read, r.endErr(err)
		}
		if n == 0 {
			return read, io.ErrNoProgress
		}
	}
	if read == 0 {
		return 0, io.EOF
	}
	return read, nil
}

// endErr prefers the request's own end over its symptoms, such as a cut encrypted block that
// fails authentication. An inner context that ends while the request is alive keeps its error.
func (r *downloadReader) endErr(err error) error {
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	// varc compares with == and would take a bare io.ErrUnexpectedEOF for a clean end, then reopen for ever.
	if err == io.ErrUnexpectedEOF {
		return fmt.Errorf("%w: %w", errPartEndedEarly, err)
	}
	return err
}

func (r *downloadReader) ReadAt(p []byte, off int64) (int, error) {
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off < 0 {
		return 0, fmt.Errorf("download reader: negative offset %d", off)
	}
	if off >= r.length {
		return 0, io.EOF
	}
	want := len(p)
	if off+int64(want) > r.length {
		want = int(r.length - off)
	}

	read := 0
	for read < want {
		if err := r.ctx.Err(); err != nil {
			return read, err
		}
		segment, segmentStart, err := r.segmentAt(off + int64(read))
		if err != nil {
			return read, err
		}
		segmentOffset := off + int64(read) - segmentStart
		span := min(int64(want-read), segment.length-segmentOffset)
		n, err := r.readSegmentAt(p[read:read+int(span)], segment, segmentOffset)
		read += n
		if err != nil {
			return read, r.endErr(err)
		}
		if n != int(span) {
			return read, io.ErrUnexpectedEOF
		}
	}
	if want < len(p) {
		return read, io.EOF
	}
	return read, nil
}

func (r *downloadReader) Seek(offset int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	var abs int64
	switch whence {
	case io.SeekStart:
		abs = offset
	case io.SeekCurrent:
		abs = r.pos + offset
	case io.SeekEnd:
		abs = r.length + offset
	default:
		return r.pos, fmt.Errorf("download reader: invalid whence %d", whence)
	}
	if abs < 0 {
		abs = 0
	}
	if abs > r.length {
		abs = r.length
	}
	if r.reader != nil {
		_ = r.reader.Close()
		r.reader = nil
	}
	r.pos = abs
	return r.pos, nil
}

func (r *downloadReader) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	if r.reader != nil {
		_ = r.reader.Close()
		r.reader = nil
	}
	r.mu.Unlock()
	if r.sessionOwner {
		return r.session.Close()
	}
	return nil
}

func (r *downloadReader) segmentAt(off int64) (downloadSegment, int64, error) {
	var start int64
	for _, segment := range r.parts {
		end := start + segment.length
		if off < end {
			return segment, start, nil
		}
		start = end
	}
	return downloadSegment{}, 0, io.EOF
}

func (r *downloadReader) readSegmentAt(p []byte, segment downloadSegment, off int64) (int, error) {
	span := int64(len(p))
	reader, err := r.openPartReader(segment, segment.offset+off, span)
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	n, err := io.ReadFull(reader, p)
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return n, err
	}
	return n, err
}

func (r *downloadReader) partCipher(salt string) (*contentcrypto.Cipher, error) {
	r.cipherMu.Lock()
	defer r.cipherMu.Unlock()
	if cipher := r.ciphers[salt]; cipher != nil {
		return cipher, nil
	}
	cipher, err := contentcrypto.NewCipher(r.key, salt)
	if err != nil {
		return nil, err
	}
	if r.ciphers == nil {
		r.ciphers = make(map[string]*contentcrypto.Cipher)
	}
	r.ciphers[salt] = cipher
	return cipher, nil
}

func (r *downloadReader) openPartReader(segment downloadSegment, partOffset, span int64) (io.ReadCloser, error) {
	var reader io.ReadCloser
	var err error
	if r.file.Encryption {
		if !segment.part.Salt.Valid || segment.part.Salt.String == "" {
			return nil, ErrCorruptPartLayout
		}
		cipher, cipherErr := r.partCipher(segment.part.Salt.String)
		if cipherErr != nil {
			return nil, fmt.Errorf("create part cipher: %w", cipherErr)
		}
		reader, err = r.openEncryptedPart(cipher, segment.part, partOffset, span)
	} else {
		reader, err = r.session.OpenRange(r.ctx, telegramstore.RangeRequest{
			UserID: r.userID, ChannelID: segment.part.ChannelID, MessageID: segment.part.MessageID,
			Offset: partOffset, Length: span, Siblings: r.messages[segment.part.ChannelID],
		})
	}
	if err != nil {
		return nil, partError(r.userID, segment.part, "open", r.proveDamage(segment, err))
	}
	return partReader{reader, r, segment}, nil
}

// openEncryptedPart reads the header of a part once and keeps it for later seeks. A wrong header
// cannot give wrong plaintext, only a failed authentication, so it is then read again.
func (r *downloadReader) openEncryptedPart(cipher *contentcrypto.Cipher, part *sqlcgen.FilePart, partOffset, span int64) (io.ReadCloser, error) {
	open := func(ctx context.Context, offset, limit int64) (io.ReadCloser, error) {
		return r.session.OpenRange(ctx, telegramstore.RangeRequest{
			UserID: r.userID, ChannelID: part.ChannelID, MessageID: part.MessageID,
			Offset: offset, Length: limit, Siblings: r.messages[part.ChannelID],
		})
	}
	var header [contentcrypto.FileHeaderSize]byte
	if r.headers == nil {
		return cipher.DecryptDataSeekHeader(r.ctx, open, partOffset, span, &header, false)
	}
	headerKey := cache.Key("crypto", "header", part.ChannelID, part.MessageID, part.Salt.String)
	// A read from the start gets the header in its data range.
	if partOffset > 0 && r.headers.Get(r.ctx, headerKey, &header) == nil {
		reader, err := cipher.DecryptDataSeekHeader(r.ctx, open, partOffset, span, &header, true)
		if !errors.Is(err, contentcrypto.ErrorEncryptedBadMagic) && !errors.Is(err, contentcrypto.ErrorAuthentication) {
			return reader, err
		}
		_ = r.headers.Delete(r.ctx, headerKey)
	}
	reader, err := cipher.DecryptDataSeekHeader(r.ctx, open, partOffset, span, &header, false)
	if err != nil {
		return nil, err
	}
	_ = r.headers.Set(r.ctx, headerKey, &header, 4*time.Hour)
	return reader, nil
}

func planSegments(parts []*sqlcgen.FilePart, totalSize, offset, requestedLength int64) ([]downloadSegment, int64, error) {
	length, err := normalizeDownloadRange(totalSize, offset, requestedLength)
	if err != nil {
		return nil, 0, err
	}
	if totalSize == 0 {
		if len(parts) != 0 || offset != 0 || length != 0 {
			return nil, 0, ErrCorruptPartLayout
		}
		return nil, 0, nil
	}

	var layoutSize int64
	for index, part := range parts {
		if part == nil || part.PartNo != int32(index+1) || !part.PlainSize.Valid || part.PlainSize.Int64 <= 0 || part.ChannelID == 0 || part.MessageID <= 0 || !part.StoredSize.Valid || part.StoredSize.Int64 <= 0 {
			return nil, 0, ErrCorruptPartLayout
		}
		layoutSize += part.PlainSize.Int64
	}
	if layoutSize != totalSize {
		return nil, 0, ErrCorruptPartLayout
	}
	if length == 0 {
		return nil, 0, nil
	}

	end := offset + length
	segments := make([]downloadSegment, 0)
	var partStart int64
	for _, part := range parts {
		partEnd := partStart + part.PlainSize.Int64
		if end <= partStart {
			break
		}
		if offset < partEnd && end > partStart {
			segmentStart := max(offset, partStart)
			segmentEnd := min(end, partEnd)
			segments = append(segments, downloadSegment{
				part: part, start: partStart, offset: segmentStart - partStart, length: segmentEnd - segmentStart,
			})
		}
		partStart = partEnd
	}
	if len(segments) == 0 {
		return nil, 0, ErrRangeNotSatisfiable
	}
	return segments, length, nil
}

func normalizeDownloadRange(totalSize, offset, requestedLength int64) (int64, error) {
	if totalSize < 0 || offset < 0 || requestedLength < -1 || offset > totalSize {
		return 0, ErrRangeNotSatisfiable
	}
	length := requestedLength
	available := totalSize - offset
	if length == -1 || length > available {
		length = available
	}
	if length < 0 {
		return 0, ErrRangeNotSatisfiable
	}
	return length, nil
}

func fileContentType(file *sqlcgen.File) string {
	if file.MimeType.Valid && file.MimeType.String != "" {
		return file.MimeType.String
	}
	return "application/octet-stream"
}

func fileETag(file *sqlcgen.File) string {
	if file.HashValue.Valid {
		return file.HashValue.String
	}
	return ""
}

type nopDownloadReader struct {
	*bytes.Reader
}

func (nopDownloadReader) Close() error { return nil }
