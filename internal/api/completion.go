package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"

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
