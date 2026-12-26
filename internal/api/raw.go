package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
	"github.com/tgdrive/teldrive/v2/internal/shares"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

// RawHandler implements ogen raw response operations. The generated router owns
// routing, parameter decoding, security, and error serialization; this type only
// writes successful streaming responses directly to the ResponseWriter.
type RawHandler struct {
	handler *Handler
	lost    lostContent
}

func NewRawHandler(handler *Handler) *RawHandler {
	raw := &RawHandler{handler: handler}
	if handler != nil && handler.Downloader != nil {
		raw.lost.mark = handler.Downloader.RecordLostPart
	}
	return raw
}

func (h *RawHandler) DownloadFile(ctx context.Context, params gen.DownloadFileParams, w http.ResponseWriter) error {
	if h.handler == nil || h.handler.Catalog == nil || h.handler.Downloader == nil {
		return mapServiceError(ErrOperationUnavailable)
	}
	fileID := googleUUID(params.FileId)
	file, err := h.handler.resolveFileContent(ctx, fileID)
	if err != nil {
		return mapServiceError(err)
	}
	if params.W.IsSet() || params.H.IsSet() || params.Q.IsSet() {
		err := h.resizeImage(ctx, w, fileID, file, params)
		if isContentLost(err) {
			h.lost.report(ctx, time.Now(), fileID, file.Name, err)
		}
		return err
	}
	return h.streamFile(ctx, w, file.UserID, fileID, file, params.Range, params.IfNoneMatch, params.IfRange, params.Download.IsSet() || params.D.IsSet())
}

func (h *RawHandler) DownloadFileLegacy(ctx context.Context, params gen.DownloadFileLegacyParams, w http.ResponseWriter) error {
	return h.DownloadFile(ctx, gen.DownloadFileParams{
		Range: params.Range, IfNoneMatch: params.IfNoneMatch, IfRange: params.IfRange, Download: params.Download, D: params.D, FileId: params.FileId,
		W: params.W, H: params.H, Q: params.Q,
	}, w)
}

func (h *RawHandler) DownloadPublicShare(ctx context.Context, params gen.DownloadPublicShareParams, w http.ResponseWriter) error {
	if h.handler == nil || h.handler.Shares == nil || h.handler.Downloader == nil {
		return mapServiceError(ErrOperationUnavailable)
	}
	input := shares.ContentRequest{Token: params.Token, Password: params.XSharePassword.Or(""), Session: params.TeldriveShareDownload.Or("")}
	resolved, err := h.handler.Shares.ResolveContent(ctx, input)
	if err != nil {
		return mapServiceError(err)
	}
	file := resolved.File
	if input.Session != "" {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	etag := contentETag(file)
	if !params.Range.IsSet() && ifNoneMatch(params.IfNoneMatch) == string(etag) {
		w.Header().Set("ETag", string(etag))
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	resolved, err = h.handler.Shares.ReserveContentDownload(ctx, input)
	if err != nil {
		return mapServiceError(err)
	}
	file = resolved.File
	fileID, ok := dbtypes.GoogleUUID(file.ID)
	if !ok {
		return mapServiceError(transfer.ErrInvalidDownload)
	}
	return h.streamFile(ctx, w, resolved.Share.OwnerID, fileID, file, params.Range, params.IfNoneMatch, params.IfRange, params.Download.IsSet() || params.D.IsSet())
}

func (h *RawHandler) DownloadPublicShareLegacy(ctx context.Context, params gen.DownloadPublicShareLegacyParams, w http.ResponseWriter) error {
	return h.DownloadPublicShare(ctx, gen.DownloadPublicShareParams{
		XSharePassword: params.XSharePassword, Range: params.Range, IfNoneMatch: params.IfNoneMatch, IfRange: params.IfRange,
		TeldriveShareDownload: params.TeldriveShareDownload,
		Download:              params.Download, D: params.D, Token: params.Token,
	}, w)
}

func (h *RawHandler) DownloadPublicShareFile(ctx context.Context, params gen.DownloadPublicShareFileParams, w http.ResponseWriter) error {
	if h.handler == nil || h.handler.Shares == nil || h.handler.Downloader == nil {
		return mapServiceError(ErrOperationUnavailable)
	}
	fileID := googleUUID(params.FileId)
	input := shares.ContentRequest{Token: params.Token, Password: params.XSharePassword.Or(""), Session: params.TeldriveShareDownload.Or(""), FileID: &fileID}
	resolved, err := h.handler.Shares.ResolveContent(ctx, input)
	if err != nil {
		return mapServiceError(err)
	}
	file := resolved.File
	if input.Session != "" {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	etag := contentETag(file)
	if !params.Range.IsSet() && ifNoneMatch(params.IfNoneMatch) == string(etag) {
		w.Header().Set("ETag", string(etag))
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	resolved, err = h.handler.Shares.ReserveContentDownload(ctx, input)
	if err != nil {
		return mapServiceError(err)
	}
	return h.streamFile(ctx, w, resolved.Share.OwnerID, fileID, resolved.File, params.Range, params.IfNoneMatch, params.IfRange, params.Download.IsSet() || params.D.IsSet())
}

func (h *RawHandler) DownloadPublicShareFileLegacy(ctx context.Context, params gen.DownloadPublicShareFileLegacyParams, w http.ResponseWriter) error {
	return h.DownloadPublicShareFile(ctx, gen.DownloadPublicShareFileParams{
		XSharePassword: params.XSharePassword, Range: params.Range, IfNoneMatch: params.IfNoneMatch, IfRange: params.IfRange,
		TeldriveShareDownload: params.TeldriveShareDownload,
		Download:              params.Download, D: params.D, Token: params.Token, FileId: params.FileId,
	}, w)
}

func (h *RawHandler) streamFile(ctx context.Context, w http.ResponseWriter, userID int64, fileID uuid.UUID, file *sqlcgen.File, rangeValue gen.OptString, noneMatch gen.OptETag, ifRange gen.OptString, attachment bool) error {
	if file.Kind != sqlcgen.FileKindFile || file.Status != sqlcgen.FileStatusActive || !file.Size.Valid || file.Size.Int64 < 0 {
		return mapServiceError(transfer.ErrInvalidDownload)
	}
	etag := contentETag(file)
	if value, ok := ifRange.Get(); ok && strings.TrimSpace(value) != string(etag) {
		// RFC 9110 13.1.5: a stale, weak or date validator turns the range request into a full 200.
		rangeValue = gen.OptString{}
	}
	rangeSpec, partial, err := parseRange(rangeValue, file.Size.Int64)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", file.Size.Int64))
		return mapServiceError(err)
	}
	if !partial && ifNoneMatch(noneMatch) == string(etag) {
		w.Header().Set("ETag", string(etag))
		w.WriteHeader(http.StatusNotModified)
		return nil
	}

	stream := h.handler.streams.start(ctx, userID, fileID, file, rangeSpec.Offset)
	defer stream.end()
	download, err := h.handler.Downloader.Open(ctx, transfer.DownloadRequest{
		Attachment: attachment,
		UserID:     userID, FileID: fileID, Offset: rangeSpec.Offset, Length: rangeSpec.Length,
	})
	if err != nil {
		if isTelegramPartGone(err) || ctx.Err() == nil && errors.Is(err, context.Canceled) {
			// Opening asks Telegram for part sizes older uploads didn't record.
			h.noteUnread(ctx, fileID, file.Name, rangeSpec, err)
			return mapStreamError(err)
		}
		return mapServiceError(err)
	}
	defer download.Reader.Close()
	content := watchedReader{download.Reader, stream}

	// Read the first bytes before committing the status line: when Telegram can't serve the
	// part, the client gets an error status instead of a 206 that ends early with nothing in it.
	first := make([]byte, min(rangeSpec.Length, streamFirstRead))
	firstN := 0
	if len(first) > 0 {
		firstN, err = io.ReadAtLeast(content, first, 1)
		if firstN == 0 {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			h.noteUnread(ctx, fileID, file.Name, rangeSpec, err)
			metrics.ObserveStreamFailure("preflight", ErrorKind(err))
			return mapStreamError(err)
		}
	}

	status := http.StatusOK
	if partial {
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", rangeSpec.Offset, rangeSpec.Offset+rangeSpec.Length-1, download.TotalSize))
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Disposition", contentDisposition(file.Name, attachment))
	w.Header().Set("Content-Length", strconv.FormatInt(rangeSpec.Length, 10))
	w.Header().Set("Content-Type", download.ContentType)
	w.Header().Set("ETag", string(etag))
	w.Header().Set("Last-Modified", file.ModTime.Time.UTC().Format(http.TimeFormat))
	w.Header().Set("X-Accel-Buffering", "no")
	idle := idleWriter(ctx, w, h.handler.StreamReadIdle, h.handler.StreamWriteIdle)
	w = idle
	NoteFirstByte(ctx)
	w.WriteHeader(status)
	n, err := w.Write(first[:firstN])
	written := int64(n)
	if err == nil {
		var copied int64
		copied, err = io.CopyN(w, sourceReader{content}, rangeSpec.Length-int64(firstN))
		written += copied
	}
	if err != nil {
		// Headers are already committed, so a JSON error response cannot replace
		// this stream. The Content-Length mismatch tells the client it was truncated.
		// Only the source ends with io.EOF or a sourceError; any other error is a failed write to the client.
		completion := CompletionClientCancel
		var upstream sourceError
		if errors.Is(err, io.EOF) || errors.As(err, &upstream) {
			completion = ClassifyStream(ctx, written, rangeSpec.Length, err)
			if completion == CompletionClientCancel && idle.deadlines.readPassed() {
				completion = CompletionIdleTimeout
				NoteIdleTimeout(ctx)
			}
		}
		metrics.ObserveStreamFailure(completion, ErrorKind(err))
		level := slog.LevelError
		if completion == CompletionClientCancel {
			level = slog.LevelDebug // a player that skips or closes the film
		} else if completion == CompletionShutdown {
			level = slog.LevelWarn
		} else if isContentLost(err) {
			h.lost.report(ctx, time.Now(), fileID, file.Name, err)
			level = slog.LevelDebug
		}
		slog.LogAttrs(ctx, level, "api.stream_failed", append([]slog.Attr{
			slog.String("stage", "stream"),
			slog.String("request_id", middleware.GetReqID(ctx)),
			slog.String("file_id", fileID.String()),
			slog.Int64("offset", rangeSpec.Offset),
			slog.Int64("bytes", written),
			slog.Int64("expected_bytes", rangeSpec.Length),
			slog.String("completion", completion),
		}, failureAttrs(err)...)...)
	}
	return nil
}

// noteUnread tells the access log which read failed before its first byte, or reports lost content.
func (h *RawHandler) noteUnread(ctx context.Context, fileID uuid.UUID, name string, read byteRange, err error) {
	if notes := requestNotes(ctx); notes != nil {
		notes.Attrs = append(notes.Attrs, slog.Any("file_id", fileID), slog.Int64("offset", read.Offset), slog.Int64("length", read.Length))
	}
	if isContentLost(err) {
		h.lost.report(ctx, time.Now(), fileID, name, err)
	}
}

// streamFirstRead is how much of a stream is read before the response status is sent.
const streamFirstRead = 64 << 10

// sourceError marks a failed read of the content, so that it isn't taken for a failed write to the client.
type sourceError struct{ error }

func (e sourceError) Unwrap() error { return e.error }

type sourceReader struct{ io.Reader }

func (r sourceReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		err = sourceError{err}
	}
	return n, err
}

// mapStreamError is the response for a stream that failed before its first byte: errors with
// their own status and database errors keep it, anything else is Telegram (the storage behind the request) failing.
// The details, which name Telegram messages, stay in the log.
func mapStreamError(err error) error {
	if isContentLost(err) {
		// Missing content is terminal: 410 content_unavailable tells clients not to retry.
		return mapServiceError(err)
	}
	if isTelegramPartGone(err) {
		return problem(http.StatusBadGateway, "telegram_part_unavailable", "Telegram could not serve a part of this file", err)
	}
	if errors.Is(err, context.Canceled) {
		// The request is alive, so the cancel came from the Telegram side.
		return problem(http.StatusBadGateway, "telegram_read_failed", "reading this file from Telegram failed", err)
	}
	mapped := mapServiceError(err)
	p, _ := errors.AsType[*Problem](mapped)
	// A flood wait gets no Retry-After here: another bot can often serve the next read at once.
	flooded := p != nil && p.Status == http.StatusServiceUnavailable && floodWait(err) > 0
	if flooded || p != nil && p.Status == http.StatusInternalServerError && !isPgxError(err) {
		return problem(http.StatusBadGateway, "telegram_read_failed", "reading this file from Telegram failed", err)
	}
	return mapped
}

// isTelegramPartGone: Telegram answered, but can't serve the part: its message or document is
// gone, or -503 "Timeout" (the file DC couldn't read it), also when that was still being retried
// as the deadline ran out.
func isTelegramPartGone(err error) bool {
	if isContentLost(err) {
		return true
	}
	var rpc *tgerr.Error
	return errors.As(err, &rpc) && rpc.Code == -503
}

func isExpectedStreamEnd(ctx context.Context, err error) bool {
	return ctx.Err() != nil || isClientDisconnect(err)
}

func isClientDisconnect(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE)
}

func ifNoneMatch(value gen.OptETag) string {
	if value, ok := value.Get(); ok {
		return strings.TrimSpace(string(value))
	}
	return ""
}

// streamDeadlines turns the server's whole-request read and write timeouts into idle
// timeouts: both connection deadlines move forward before every read or write. The read
// deadline also matters on downloads, where net/http's background read cancels the
// request context once it passes. The server resets both before the next request.
// Once ctx is cancelled they stay where they are; a non-zero end then limits further writes.
type streamDeadlines struct {
	ctx         context.Context
	controller  *http.ResponseController
	read, write time.Duration
	end         time.Duration
	extended    atomic.Pointer[time.Time] // parts of an upload body may be read by other goroutines
	paused      bool                      // the client took longer than read to accept the last write
}

// readPassed reports that the read deadline has ended the request, and neither the
// client nor its pause.
func (d *streamDeadlines) readPassed() bool {
	extended := d.extended.Load()
	return d.read > 0 && !d.paused && extended != nil && time.Since(*extended) >= d.read
}

func (d *streamDeadlines) extend() error {
	if d.ctx.Err() != nil {
		return nil
	}
	now := time.Now()
	d.extended.Store(&now)
	if d.read > 0 {
		if err := d.controller.SetReadDeadline(now.Add(d.read)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
	}
	if d.write > 0 {
		if err := d.controller.SetWriteDeadline(now.Add(d.write)); err != nil && !errors.Is(err, http.ErrNotSupported) {
			return err
		}
	}
	if d.end > 0 && d.ctx.Err() != nil { // the cancel set its deadline just before this one
		_ = d.controller.SetWriteDeadline(now.Add(d.end))
	}
	return nil
}

// idleResponseWriter hides http.response's ReadFrom on purpose, so io.Copy writes in
// chunks and every chunk gets a fresh deadline.
type idleResponseWriter struct {
	http.ResponseWriter
	deadlines *streamDeadlines
}

func (w *idleResponseWriter) WriteHeader(status int) {
	_ = w.deadlines.extend()
	w.ResponseWriter.WriteHeader(status)
}

func (w *idleResponseWriter) Write(p []byte) (int, error) {
	if err := w.deadlines.extend(); err != nil {
		return 0, err
	}
	started := time.Now()
	n, err := w.ResponseWriter.Write(p)
	w.deadlines.paused = time.Since(started) >= w.deadlines.read
	return n, err
}

func (w *idleResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type idleRequestBody struct {
	io.ReadCloser
	deadlines *streamDeadlines
}

func (b *idleRequestBody) Read(p []byte) (int, error) {
	if err := b.deadlines.extend(); err != nil {
		return 0, err
	}
	return b.ReadCloser.Read(p)
}

// StreamEndTimeout is how long a cancelled content or event stream may still write.
const StreamEndTimeout = time.Second

func idleWriter(ctx context.Context, w http.ResponseWriter, read, write time.Duration) *idleResponseWriter {
	return &idleResponseWriter{ResponseWriter: w, deadlines: &streamDeadlines{ctx: ctx, controller: http.NewResponseController(w), read: read, write: write, end: StreamEndTimeout}}
}

// idleUpload makes r.Body and the returned writer extend the connection deadlines.
func idleUpload(w http.ResponseWriter, r *http.Request, read, write time.Duration) *idleResponseWriter {
	deadlines := &streamDeadlines{ctx: r.Context(), controller: http.NewResponseController(w), read: read, write: write}
	r.Body = &idleRequestBody{ReadCloser: r.Body, deadlines: deadlines}
	return &idleResponseWriter{ResponseWriter: w, deadlines: deadlines}
}

// maxRequestBody bounds every body that is decoded in memory. The largest bulk
// request, 500 file ids, needs 20 KB; 500 reader bookmarks still have 2 KB each.
const maxRequestBody = 1 << 20

// boundRequestBodies applies idleUpload to the upload-part routes, which stream
// their body, and maxRequestBody to all others.
func boundRequestBodies(handler *Handler, routes *gen.Server, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			if route, ok := routes.FindPath(r.Method, r.URL); ok {
				switch route.Name() {
				case gen.PutUploadPartOperation, gen.PutGuardedUploadPartOperation, gen.PutPublicShareUploadPartOperation:
					upload := idleUpload(w, r, handler.StreamReadIdle, handler.StreamWriteIdle)
					next.ServeHTTP(upload, r)
					if r.Context().Err() != nil && upload.deadlines.readPassed() {
						NoteIdleTimeout(r.Context())
					}
					return
				}
			}
		}
		if r.ContentLength > maxRequestBody {
			ErrorHandler(r.Context(), w, r, &http.MaxBytesError{Limit: maxRequestBody})
			return
		}
		if r.ContentLength != 0 {
			r.Body = http.MaxBytesReader(w, r.Body, maxRequestBody)
		}
		next.ServeHTTP(w, r)
	})
}
