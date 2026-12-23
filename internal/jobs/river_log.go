package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

// riverLog gives the lines of River our format and level: its errors carry the full text, and a
// PostgreSQL one names the host and the user. That text is written at debug only. What River tells
// at info is routine, or a failed job, which jobFailures reports.
type riverLog struct{ slog.Handler }

func (h riverLog) Enabled(ctx context.Context, level slog.Level) bool {
	if level < slog.LevelWarn {
		level = slog.LevelDebug
	}
	return h.Handler.Enabled(ctx, level)
}

func (h riverLog) Handle(ctx context.Context, record slog.Record) error {
	reduced := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	private := false
	record.Attrs(func(attr slog.Attr) bool {
		attrs := riverErrorAttrs(attr)
		private = private || attrs != nil
		if attrs == nil {
			attrs = []slog.Attr{attr}
		}
		reduced.AddAttrs(attrs...)
		return true
	})
	visible := record.Level >= slog.LevelWarn && !reportedByJobFailures(record.Message)
	if (private || !visible) && h.Handler.Enabled(ctx, slog.LevelDebug) {
		full := record.Clone()
		full.Level = slog.LevelDebug
		if err := h.Handler.Handle(ctx, full); err != nil {
			return err
		}
	}
	if !visible {
		return nil
	}
	return h.Handler.Handle(ctx, reduced)
}

func (h riverLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return riverLog{h.Handler.WithAttrs(attrs)}
}

func (h riverLog) WithGroup(name string) slog.Handler { return riverLog{h.Handler.WithGroup(name)} }

// reportedByJobFailures finds the errors of one job that River writes before it calls the error handler.
func reportedByJobFailures(message string) bool {
	return strings.HasSuffix(message, ": panic recovery; possible bug with Worker") ||
		strings.HasSuffix(message, ": Unhandled job kind") ||
		strings.HasSuffix(message, ": Job row couldn't be decoded; failing attempt without working it")
}

var sqlStateText = regexp.MustCompile(`\(SQLSTATE ([0-9A-Z]{5})\)`)

// riverErrorAttrs replaces an error, or returns nil for any other attribute. River mostly hands over
// the text alone, and then only its fixed parts are known.
func riverErrorAttrs(attr slog.Attr) []slog.Attr {
	if err, ok := attr.Value.Any().(error); ok {
		return logging.ErrorAttrs(err)
	}
	if attr.Key != "err" && attr.Key != "error" && attr.Key != "panic_val" {
		return nil
	}
	text := attr.Value.String()
	state := ""
	if match := sqlStateText.FindStringSubmatch(text); match != nil {
		state = match[1]
	}
	kind := logging.ErrorKind(&pgconn.PgError{Code: state})
	switch {
	case strings.Contains(text, "failed to connect to `"):
		kind = logging.ErrorKindDBConnectFailed
	case state != "":
	case strings.HasSuffix(text, "conn closed"):
		kind = logging.ErrorKindDBConnectionLost
	case strings.HasSuffix(text, context.Canceled.Error()):
		kind = logging.ErrorKindCanceled
	case strings.HasSuffix(text, context.DeadlineExceeded.Error()):
		kind = logging.ErrorKindDeadlineExceeded
	}
	attrs := []slog.Attr{slog.String("error_kind", kind)}
	if state != "" {
		attrs = append(attrs, slog.String("sqlstate", state))
	}
	return attrs
}

// jobFailures writes one line for each failed attempt of a job. River does not call it for a job
// that was cancelled or that a shutdown interrupted.
type jobFailures struct{ logger *slog.Logger }

func (f jobFailures) HandleError(ctx context.Context, job *rivertype.JobRow, err error) *river.ErrorHandlerResult {
	level := slog.LevelWarn
	if job.Attempt >= job.MaxAttempts {
		level = slog.LevelError
	}
	f.logger.LogAttrs(ctx, level, "job.failed", append(jobAttrs(job), logging.ErrorAttrs(err)...)...)
	return nil
}

func (f jobFailures) HandlePanic(ctx context.Context, job *rivertype.JobRow, panicVal any, trace string) *river.ErrorHandlerResult {
	attrs := []slog.Attr{slog.String("error_types", fmt.Sprintf("%T", panicVal))}
	if err, ok := panicVal.(error); ok {
		attrs = logging.ErrorAttrs(err)
	}
	f.logger.LogAttrs(ctx, slog.LevelError, "job.panicked", append(jobAttrs(job), attrs...)...)
	f.logger.LogAttrs(ctx, slog.LevelDebug, "job.panic_trace", slog.Int64("job_id", job.ID), slog.String("trace", trace))
	return nil
}

func jobAttrs(job *rivertype.JobRow) []slog.Attr {
	return []slog.Attr{
		slog.String("job_kind", job.Kind), slog.Int64("job_id", job.ID), slog.String("queue", job.Queue),
		slog.Int("attempt", job.Attempt), slog.Int("max_attempts", job.MaxAttempts),
	}
}
