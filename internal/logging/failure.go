package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"syscall"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgconn"
)

// Error kinds are a closed set so log lines carry no free-form text.
const (
	ErrorKindCanceled         = "canceled"
	ErrorKindDeadlineExceeded = "deadline_exceeded"
	ErrorKindBrokenPipe       = "broken_pipe"
	ErrorKindConnectionReset  = "connection_reset"
	ErrorKindStreamTruncated  = "stream_truncated"
	ErrorKindDBConnectFailed  = "database_connect_failed"
	ErrorKindDBConnectionLost = "database_connection_lost"
	ErrorKindDBBusy           = "database_busy"
	ErrorKindUpstream         = "upstream"
)

// Reason is an error whose text names nothing private, so ErrorAttrs shows it.
type Reason string

func (r Reason) Error() string { return string(r) }

// ErrorAttrs says why something failed, without the text of the error: a PostgreSQL one names the
// host and the user, a Telegram one its number. telegram_error is the name of the answer, such as
// FLOOD_WAIT or Timeout.
func ErrorAttrs(err error) []slog.Attr {
	attrs := []slog.Attr{slog.String("error_kind", ErrorKind(err)), slog.String("error_types", ErrorTypes(err))}
	if state := SQLState(err); state != "" {
		attrs = append(attrs, slog.String("sqlstate", state))
	}
	if answer, ok := tgerr.As(err); ok {
		attrs = append(attrs, slog.String("telegram_error", answer.Type))
	}
	if reason, ok := errors.AsType[Reason](err); ok {
		attrs = append(attrs, slog.String("error_reason", string(reason)))
	}
	return attrs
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
	case DatabaseErrorKind(err) != "":
		return DatabaseErrorKind(err)
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorKindDeadlineExceeded
	case errors.Is(err, syscall.EPIPE):
		return ErrorKindBrokenPipe
	case errors.Is(err, syscall.ECONNRESET):
		return ErrorKindConnectionReset
	case errors.Is(err, io.ErrUnexpectedEOF):
		return ErrorKindStreamTruncated
	default:
		return ErrorKindUpstream
	}
}

// DatabaseErrorKind names a PostgreSQL failure that a retry may outlive, or returns "": a refused or lost
// connection, or a transaction that ended with a lock or time limit, a deadlock or a lack of memory.
// A bare io.ErrUnexpectedEOF stays out: pgx returns it untyped, so it looks the same as a cut upload or Telegram read.
func DatabaseErrorKind(err error) string {
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return ErrorKindDBConnectFailed
	}
	state := SQLState(err)
	if errors.Is(err, pgconn.ErrConnClosed) || strings.HasPrefix(state, "08") || state == "57P01" || state == "57P02" || state == "57P03" {
		return ErrorKindDBConnectionLost
	}
	switch state {
	case "55P03", "57014", "25P04", "40P01", "53200":
		return ErrorKindDBBusy
	}
	// A failed write on an idle connection that was reset: pgconn has no other mark for it.
	var driverErr interface{ SafeToRetry() bool }
	var networkErr *net.OpError
	if errors.As(err, &driverErr) && errors.As(err, &networkErr) {
		return ErrorKindDBConnectionLost
	}
	return ""
}

// SQLState returns the code of a PostgreSQL error, or "".
func SQLState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}
