package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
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
	FirstByte time.Time // when the answer of a content read began
	Logged    bool      // another line tells the event
	Attrs     []slog.Attr
}

type requestNotesKey struct{}

func WithRequestNotes(ctx context.Context) (context.Context, *RequestNotes) {
	notes := new(RequestNotes)
	return context.WithValue(ctx, requestNotesKey{}, notes), notes
}

// NoteFirstByte records that the answer of a content read begins now.
func NoteFirstByte(ctx context.Context) {
	if notes := requestNotes(ctx); notes != nil {
		notes.FirstByte = time.Now()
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

// Stream error kinds are a closed set so log lines carry no free-form text.
const (
	ErrorKindCanceled         = "canceled"
	ErrorKindDeadlineExceeded = "deadline_exceeded"
	ErrorKindBrokenPipe       = "broken_pipe"
	ErrorKindConnectionReset  = "connection_reset"
	ErrorKindMessageMissing   = "telegram_message_missing"
	ErrorKindStreamTruncated  = "stream_truncated"
	ErrorKindDBConnectFailed  = "database_connect_failed"
	ErrorKindDBConnectionLost = "database_connection_lost"
	ErrorKindDBBusy           = "database_busy"
	ErrorKindUpstream         = "upstream"
)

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

// ErrorTypes names the Go types of an error chain. They tell where an unknown
// error comes from, and unlike its text they hold nothing private.
func ErrorTypes(err error) string {
	names := fmt.Sprintf("%T", err)
	switch wrapped := err.(type) {
	case interface{ Unwrap() error }:
		if cause := wrapped.Unwrap(); cause != nil {
			names += " > " + ErrorTypes(cause)
		}
	case interface{ Unwrap() []error }:
		var causes []string
		for _, cause := range wrapped.Unwrap() {
			causes = append(causes, ErrorTypes(cause))
		}
		names += " > (" + strings.Join(causes, ", ") + ")"
	}
	return names
}

// failureAttrs says why a request failed. telegram_error is the name of the answer, such as
// FLOOD_WAIT or Timeout, without its text and number.
func failureAttrs(err error) []slog.Attr {
	attrs := []slog.Attr{slog.String("error_kind", ErrorKind(err)), slog.String("error_types", ErrorTypes(err))}
	if state := sqlState(err); state != "" {
		attrs = append(attrs, slog.String("sqlstate", state))
	}
	if answer, ok := tgerr.As(err); ok {
		attrs = append(attrs, slog.String("telegram_error", answer.Type))
	}
	return attrs
}

// ErrorKind maps err into a closed set without exposing its message.
func ErrorKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return ErrorKindCanceled
	case dbUnavailable(err):
		return databaseErrorKind(err)
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorKindDeadlineExceeded
	case errors.Is(err, syscall.EPIPE):
		return ErrorKindBrokenPipe
	case errors.Is(err, syscall.ECONNRESET):
		return ErrorKindConnectionReset
	case errors.Is(err, telegramstore.ErrMessageNotFound), errors.Is(err, telegramstore.ErrDocumentNotFound):
		return ErrorKindMessageMissing
	case errors.Is(err, io.ErrUnexpectedEOF):
		return ErrorKindStreamTruncated
	default:
		return ErrorKindUpstream
	}
}
