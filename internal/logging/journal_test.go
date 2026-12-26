package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/principal"
)

func testJournal() (*slog.Logger, *Journal) {
	return WithJournal(slog.New(slog.NewJSONHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})))
}

func TestJournalKeepsOneFaultWithACounter(t *testing.T) {
	logger, journal := testJournal()
	file, upload := uuid.New(), uuid.NewString()
	for i := range 3 {
		level := slog.LevelWarn
		if i == 1 {
			level = slog.LevelError
		}
		logger.LogAttrs(context.Background(), level, "http.request", slog.Int("status", 503), slog.String("code", "service_unavailable"),
			slog.String("operation", "uploadPart"), slog.String("request_id", fmt.Sprintf("request-%d", i)), slog.Any("file_id", file), slog.String("upload_id", upload), slog.Int64("user_id", 7))
	}
	logger.Info("http.request", "status", 503)
	faults := journal.List(nil)
	if len(faults) != 1 {
		t.Fatalf("faults = %+v, want one", faults)
	}
	got := faults[0]
	if got.Count != 3 || !got.Error || got.RequestID != "request-2" || got.FileID != file.String() || got.UploadID != upload || got.User != 7 || got.Last.Before(got.First) {
		t.Fatalf("fault = %+v", got)
	}
}

// Nothing but the named attributes leaves the log, and those only in the form of a name or a number.
func TestJournalTakesOnlyNamedAttributes(t *testing.T) {
	logger, journal := testJournal()
	const secret = "s3cr3t value"
	for _, key := range []string{"error", "panic", "payload", "name", "ip", "user_agent", "query.path", "phone", "token", "dsn", "url", "method", "route"} {
		logger.Error("telegram.pool_panic", key, "s3cr3t")
	}
	for _, key := range []string{"code", "operation", "job_kind", "rpc_type", "telegram_error", "error_reason", "reason", "error_kind", "sqlstate", "request_id", "file_id", "upload_id", "status", "account_id"} {
		logger.Error("telegram.pool_panic", key, secret)
	}
	for _, state := range []any{"42p01", "42P0", "42P011", "4 P01", 42101} {
		logger.Error("telegram.pool_panic", "sqlstate", state)
	}
	logger.Error("connect postgres://user:s3cr3t@host/db", "error", errors.New("s3cr3t"))
	logger.WithGroup("s3cr3t").Error("telegram.pool_panic", "code", "s3cr3t")
	logger.With("code", "known").Error("telegram.rpc_retry_exhausted")
	faults := journal.List(nil)
	if dump := fmt.Sprintf("%+v", faults); strings.Contains(dump, "s3cr3t") {
		t.Fatalf("the journal took a value that is not on the list: %s", dump)
	}
	events := map[string]FaultCause{}
	for _, fault := range faults {
		events[fault.Event] = fault.FaultCause
	}
	if len(faults) != 3 || events[OtherEvent] != (FaultCause{Event: OtherEvent}) || events["telegram.rpc_retry_exhausted"].Code != "known" {
		t.Fatalf("faults = %+v", faults)
	}
}

func TestJournalLeavesOutWhatIsNoFaultOrIsToldElsewhere(t *testing.T) {
	logger, journal := testJournal()
	logger.Warn("http.request", "status", 404, "code", "not_found")
	logger.Warn("http.request", "status", 503, "completion", "client_cancel")
	logger.Warn("job.failed", "job_kind", "uploads.import")
	logger.Warn("api.lost_content_not_recorded", "file_id", uuid.New())
	logger.Warn("telegram.flood_wait", "account_id", int64(5), "wait_seconds", int64(3), "rpc_type", "upload.getFile")
	if faults := journal.List(nil); len(faults) != 0 {
		t.Fatalf("faults = %+v, want none", faults)
	}
	logger.Warn("http.request", "status", 409, "code", "channel_full")
	logger.Warn("http.request", "status", 409, "code", "channel_unavailable", "channel_id", int64(7))
	logger.Warn("telegram.flood_wait", "account_id", int64(5), "wait_seconds", int64(300), "rpc_type", "upload.getFile")
	faults := journal.List(nil)
	if len(faults) != 3 {
		t.Fatalf("faults = %+v, want a full channel, one that is gone and a long wait", faults)
	}
	for _, fault := range faults {
		if fault.Event == "telegram.flood_wait" && !fault.Until.Equal(fault.Last.Add(5*time.Minute)) {
			t.Fatalf("until = %v, last = %v", fault.Until, fault.Last)
		}
	}
}

func TestJournalSeparatesUsersAndMergesForAll(t *testing.T) {
	logger, journal := testJournal()
	logger.WarnContext(principal.WithIdentity(context.Background(), principal.Identity{UserID: 1}), "telegram.short_answer")
	logger.Warn("telegram.short_answer", "user_id", int64(2))
	logger.Warn("telegram.short_answer", "account_id", int64(3))
	logger.Warn("telegram.short_answer")
	only := func(user, account int64) []Fault {
		return journal.List(func(u, a int64) bool { return u == user && a == account })
	}
	for _, own := range [][2]int64{{1, 0}, {2, 0}, {0, 3}, {0, 0}} {
		if faults := only(own[0], own[1]); len(faults) != 1 || faults[0].Count != 1 {
			t.Fatalf("faults of %v = %+v", own, faults)
		}
	}
	if faults := journal.List(nil); len(faults) != 1 || faults[0].Count != 4 {
		t.Fatalf("faults of all = %+v", faults)
	}
}

func TestJournalIsBounded(t *testing.T) {
	logger, journal := testJournal()
	var wait sync.WaitGroup
	for worker := range 4 {
		wait.Go(func() {
			for i := range journalFaults {
				logger.Warn("telegram.rpc_retry_exhausted", "code", fmt.Sprintf("code_%d_%d", worker, i))
				if i%100 == 0 {
					journal.List(nil)
				}
			}
		})
	}
	wait.Wait()
	logger.Warn("telegram.rpc_retry_exhausted", "code", "newest")
	faults := journal.List(nil)
	if len(faults) != journalFaults || faults[0].Code != "newest" {
		t.Fatalf("%d faults, newest %+v", len(faults), faults[0])
	}
}

func BenchmarkJournal(b *testing.B) {
	attrs := []slog.Attr{
		slog.Int("status", 503), slog.String("method", "PUT"), slog.String("operation", "uploadPart"), slog.String("request_id", uuid.NewString()),
		slog.String("ip", "127.0.0.1"), slog.String("code", "service_unavailable"), slog.String("error_kind", "timeout"), slog.Int64("user_id", 7),
	}
	bare := slog.New(slog.NewJSONHandler(io.Discard, nil))
	journaled, _ := WithJournal(bare)
	full, journal := WithJournal(bare)
	for i := range journalFaults {
		full.Warn("telegram.rpc_retry_exhausted", "code", fmt.Sprint("c", i))
	}
	_ = journal
	run := func(name string, logger *slog.Logger, level slog.Level) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				logger.LogAttrs(context.Background(), level, "http.request", attrs...)
			}
		})
	}
	run("info/bare", bare, slog.LevelInfo)
	run("info/journal", journaled, slog.LevelInfo)
	run("debug/bare", bare, slog.LevelDebug)
	run("debug/journal", journaled, slog.LevelDebug)
	run("warn/bare", bare, slog.LevelWarn)
	run("warn/journal", journaled, slog.LevelWarn)
	b.Run("warn/journal-new-fault-when-full", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			full.LogAttrs(context.Background(), slog.LevelWarn, "http.request", slog.String("code", fmt.Sprint("n", i)))
		}
	})
	b.Run("list-1000", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			journal.List(nil)
		}
	})
}
