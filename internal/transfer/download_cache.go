package transfer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"time"

	"github.com/tgdrive/varc/source"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

func (d *Downloader) openCached(ctx context.Context, request DownloadRequest) (*Download, error) {
	// Authorization and current catalog state must be checked even on a cache hit.
	file, err := d.catalog.Get(ctx, request.UserID, request.FileID)
	if err != nil {
		return nil, err
	}
	if file.Kind != sqlcgen.FileKindFile || file.Status != sqlcgen.FileStatusActive || !file.Size.Valid || file.Size.Int64 < 0 {
		return nil, ErrInvalidDownload
	}
	var keyIdentity string
	if file.Encryption {
		if d.keys == nil || !file.EncryptionKeyVersion.Valid {
			return nil, ErrEncryptionKey
		}
		key, err := d.keys.Key(ctx, request.UserID, file.EncryptionKeyVersion.Int32)
		if err != nil || key == "" {
			return nil, errors.Join(ErrEncryptionKey, err)
		}
		// A changed key must not make previously decrypted cache bytes readable
		// when the same key version is accidentally configured with a new value.
		keyIdentity = fmt.Sprintf("/%x", sha256.Sum256([]byte(key)))
	}
	length, err := normalizeDownloadRange(file.Size.Int64, request.Offset, request.Length)
	if err != nil {
		return nil, err
	}
	if time.Now().UnixNano() < d.cachePause.Load() {
		return d.openOrigin(ctx, request)
	}
	version := downloadCacheVersion(file)
	object := &downloadCacheObject{
		downloader: d, request: request, version: version,
		meta: source.Metadata{
			Size: file.Size.Int64, ETag: version + keyIdentity,
			LastModified: file.ModTime.Time, ContentType: fileContentType(file),
		},
	}
	// File IDs are globally unique. Direct and shared URLs use the same entry;
	// metadata validators invalidate its bytes when the representation changes.
	reader, err := d.cache.Open(ctx, request.FileID.String(), object)
	if d.cacheDiskFailed(err) {
		return d.openOrigin(ctx, request)
	}
	if err != nil {
		return nil, fmt.Errorf("open download cache: %w", err)
	}
	return &Download{
		Reader: &cachedDownloadReader{
			DownloadReader: cachedSection{io.NewSectionReader(reader, request.Offset, length), reader},
			diskFailed:     d.cacheDiskFailed,
			origin:         func() (DownloadReader, error) { return object.open(ctx, request) },
			start:          request.Offset, end: request.Offset + length,
		},
		File: file, Offset: request.Offset, Length: length, TotalSize: file.Size.Int64,
		ContentType: fileContentType(file), ETag: fileETag(file),
	}, nil
}

const downloadCachePause = time.Minute

// cacheDiskFailed reports whether err comes from the disk of the cache. Reads then pass the cache by
// for a while: each new try costs the retries of varc, which also keeps a write error for some seconds.
func (d *Downloader) cacheDiskFailed(err error) bool {
	var cause error
	if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
		cause = pathErr.Err
	} else if linkErr, ok := errors.AsType[*os.LinkError](err); ok {
		cause = linkErr.Err
	} else {
		return false
	}
	now, until := time.Now(), d.cachePause.Load()
	if until <= now.UnixNano() && d.cachePause.CompareAndSwap(until, now.Add(downloadCachePause).UnixNano()) {
		slog.Warn("download.cache_failed", "error", cause) // without the request: it concerns no single user
	}
	return true
}

func downloadCacheVersion(file *sqlcgen.File) string {
	return fmt.Sprintf("%d-%d-%s", file.Generation, file.Size.Int64, fileETag(file))
}

type downloadCacheObject struct {
	downloader *Downloader
	request    DownloadRequest
	version    string
	meta       source.Metadata
}

func (o *downloadCacheObject) Metadata() source.Metadata { return o.meta }

func (o *downloadCacheObject) OpenRange(ctx context.Context, start, end int64) (io.ReadCloser, error) {
	if start < 0 || end < start || end > o.meta.Size {
		return nil, source.ErrRangeNotSatisfiable
	}
	request := o.request
	request.Offset, request.Length = start, end-start
	return o.open(ctx, request)
}

// open reads from Telegram, and only the version of the file that the cache entry has.
func (o *downloadCacheObject) open(ctx context.Context, request DownloadRequest) (DownloadReader, error) {
	download, err := o.downloader.openOrigin(ctx, request)
	if err != nil {
		return nil, err
	}
	if downloadCacheVersion(download.File) != o.version {
		_ = download.Reader.Close()
		return nil, source.ErrObjectChanged
	}
	return download.Reader, nil
}

type cachedSection struct {
	*io.SectionReader
	io.Closer
}

// cachedDownloadReader goes on from Telegram when the disk of the cache fails.
type cachedDownloadReader struct {
	DownloadReader
	diskFailed func(error) bool
	origin     func() (DownloadReader, error) // nil once it is in use
	start, end int64                          // of the request in the file
}

func (r *cachedDownloadReader) Read(p []byte) (int, error) {
	n, err := r.DownloadReader.Read(p)
	if err == nil || r.origin == nil {
		return n, err
	}
	position, seekErr := r.Seek(0, io.SeekCurrent)
	if seekErr != nil {
		return n, errors.Join(err, seekErr)
	}
	if !r.diskFailed(err) {
		return n, damageWithin(err, r.start+position, r.end)
	}
	origin, openErr := r.origin()
	if openErr != nil {
		return n, errors.Join(err, openErr)
	}
	if _, seekErr = origin.Seek(position, io.SeekStart); seekErr != nil {
		_ = origin.Close()
		return n, errors.Join(err, seekErr)
	}
	_ = r.DownloadReader.Close()
	r.DownloadReader, r.origin = origin, nil
	if n > 0 {
		return n, nil
	}
	return r.DownloadReader.Read(p)
}
