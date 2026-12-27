package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

// Completion categories describe how much of the declared body the handler
// wrote. They never claim the client received it.
const (
	CompletionComplete     = "complete"
	CompletionPartial      = "partial"
	CompletionNoFirstByte  = "no_first_byte"
	CompletionClientCancel = "client_cancel"
	CompletionBackendError = "backend_error"
	CompletionShutdown     = "server_shutdown"
	// CompletionIdleTimeout: no byte moved for http.read-timeout, because Telegram or the
	// sender of an upload is silent, so the server ended the request. net/http cancels it as
	// if the client had left.
	CompletionIdleTimeout = "idle_timeout"
)

// ErrServerShutdown is the cancel cause of requests that the server ends because it stops.
var ErrServerShutdown = fmt.Errorf("server is shutting down: %w", context.Canceled)

type idleTimeoutKey struct{}

// WithIdleTimeout lets NoteIdleTimeout reach the access log.
func WithIdleTimeout(ctx context.Context) context.Context {
	return context.WithValue(ctx, idleTimeoutKey{}, new(atomic.Bool))
}

// NoteIdleTimeout records that the server, not the client, ended the request of ctx.
func NoteIdleTimeout(ctx context.Context) {
	if timeout, ok := ctx.Value(idleTimeoutKey{}).(*atomic.Bool); ok {
		timeout.Store(true)
	}
}

// RequestNotes is what a handler adds to the access log line of its request, so that one event
// makes one line. Only the goroutine of the request uses it.
type RequestNotes struct {
	FirstByte time.Time // when the answer of a content read or an ordered event stream began
	Logged    bool      // another line tells the event
	Routine   bool      // an event stream ended at the time the server had set for it
	SignedOut bool      // refused because it carried no credential
	Failed    bool      // a server error with another cause than a cancellation
	UserAgent string    // of the request, for the list of open streams
	Attrs     []slog.Attr
}

type requestNotesKey struct{}

func WithRequestNotes(ctx context.Context) (context.Context, *RequestNotes) {
	notes := new(RequestNotes)
	return context.WithValue(ctx, requestNotesKey{}, notes), notes
}

// NoteFirstByte records that the answer of a content read or an ordered event stream begins now.
func NoteFirstByte(ctx context.Context) {
	if notes := requestNotes(ctx); notes != nil {
		notes.FirstByte = time.Now()
	}
}

// NoteRoutine records that an event stream ends as planned. One that breaks does not.
func NoteRoutine(ctx context.Context) {
	if notes := requestNotes(ctx); notes != nil {
		notes.Routine = true
	}
}

// requestNotes returns nil without an access log.
func requestNotes(ctx context.Context) *RequestNotes {
	notes, _ := ctx.Value(requestNotesKey{}).(*RequestNotes)
	return notes
}

func canceledCompletion(ctx context.Context) string {
	if timeout, ok := ctx.Value(idleTimeoutKey{}).(*atomic.Bool); ok && timeout.Load() {
		return CompletionIdleTimeout
	}
	if errors.Is(context.Cause(ctx), ErrServerShutdown) {
		return CompletionShutdown
	}
	return CompletionClientCancel
}

// ClassifyResponse categorises an access log record from handler-written bytes
// and the declared Content-Length. expected is meaningful only when hasExpected.
func ClassifyResponse(ctx context.Context, status int, written, expected int64, hasExpected bool) string {
	if ctx.Err() != nil {
		return canceledCompletion(ctx)
	}
	switch status {
	case http.StatusNotModified, http.StatusNoContent:
		return CompletionComplete
	}
	if !hasExpected || written >= expected {
		return CompletionComplete
	}
	if written == 0 {
		return CompletionNoFirstByte
	}
	return CompletionPartial
}

// ClassifyStream categorises a stream failure or completion from copied bytes.
func ClassifyStream(ctx context.Context, written, expected int64, err error) string {
	if err == nil {
		if expected > 0 && written < expected {
			return CompletionPartial
		}
		return CompletionComplete
	}
	var upstream sourceError
	if ctx.Err() != nil || !errors.As(err, &upstream) && (errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET)) {
		return canceledCompletion(ctx)
	}
	if written == 0 {
		return CompletionNoFirstByte
	}
	return CompletionBackendError
}

// failureAttrs is logging.ErrorAttrs with the kinds of ErrorKind.
func failureAttrs(err error) []slog.Attr {
	attrs := logging.ErrorAttrs(err)
	attrs[0] = slog.String("error_kind", ErrorKind(err))
	return append(attrs, placeAttrs(err)...)
}

// These extend the closed set of logging.ErrorKind.
const (
	ErrorKindMessageMissing = "telegram_message_missing"
	ErrorKindContentDamaged = "content_damaged"
)

// ErrorKind maps err into a closed set without exposing its message.
func ErrorKind(err error) string {
	kind := logging.ErrorKind(err)
	missing := errors.Is(err, telegramstore.ErrMessageNotFound) || errors.Is(err, telegramstore.ErrDocumentNotFound)
	if missing && (kind == logging.ErrorKindUpstream || kind == logging.ErrorKindStreamTruncated) {
		return ErrorKindMessageMissing
	}
	if _, damaged := errors.AsType[*transfer.DamagedBlockError](err); damaged {
		return ErrorKindContentDamaged
	}
	return kind
}

// placeAttrs says which message holds the content that could not be read, and which block of it failed.
func placeAttrs(err error) []slog.Attr {
	var attrs []slog.Attr
	if part, ok := errors.AsType[*transfer.StoredPartError](err); ok {
		attrs = append(attrs, slog.Int64("part", int64(part.PartNo)), slog.Int64("message_id", part.MessageID))
	}
	if block, ok := errors.AsType[*contentcrypto.BlockError](err); ok {
		attrs = append(attrs, slog.Int64("block", block.Block))
	}
	return attrs
}
