package api

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/principal"
)

// The page takes the ID as the key of a line, so two lines may never share one.
func TestServerProblemsWithAnotherStatusOrSQLStateAreOtherProblems(t *testing.T) {
	logger, journal := logging.WithJournal(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	for _, line := range [][]any{{"status", 500}, {"status", 502}, {"status", 500, "sqlstate", "42P01"}, {"status", 500, "sqlstate", "53300"}, {"status", 500}} {
		logger.Error("http.request", line...)
	}
	ctx := principal.WithIdentity(context.Background(), principal.Identity{UserID: 1, Roles: []string{"owner"}})
	items, err := (&Handler{Journal: journal}).serverProblems(ctx, 1, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, item := range items {
		seen[problemID(item)] = true
		if !item.Status.Set {
			t.Errorf("a line without its status: %+v", item)
		}
	}
	if len(items) != 4 || len(seen) != 4 {
		t.Errorf("%d lines with %d IDs, want 4 and 4", len(items), len(seen))
	}
}

// Only bot_id is surely a bot: the other two can be the account of a user.
func TestServerProblemsNameTheBot(t *testing.T) {
	logger, journal := logging.WithJournal(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	logger.Warn("telegram.download_stream_account_dropped", "bot_id", int64(555))
	logger.Warn("telegram.short_answer", "account_id", int64(1))
	logger.Warn("telegram.rpc_retry_exhausted", "client_id", int64(1))
	ctx := principal.WithIdentity(context.Background(), principal.Identity{UserID: 1, Roles: []string{"owner"}})
	items, err := (&Handler{Journal: journal}).serverProblems(ctx, 1, time.Now())
	if err != nil || len(items) != 3 {
		t.Fatalf("items = %+v, error %v", items, err)
	}
	for _, item := range items {
		if want := item.Event == "telegram.download_stream_account_dropped"; item.BotId.Set != want || want && item.BotId.Value != 555 {
			t.Errorf("bot of %s = %+v", item.Event, item.BotId)
		}
	}
}

// The page tells a part that Telegram did not take from one that the server could not store.
func TestServerProblemsTellTheStepOfAFailedPart(t *testing.T) {
	logger, journal := logging.WithJournal(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	for _, reason := range []string{"telegram_upload_failed", "part_storage_failed"} {
		logger.Error("http.request", "status", 500, "reason", reason, "telegram_error", "FILE_PARTS_INVALID")
	}
	ctx := principal.WithIdentity(context.Background(), principal.Identity{UserID: 1, Roles: []string{"owner"}})
	items, err := (&Handler{Journal: journal}).serverProblems(ctx, 1, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]bool{}
	for _, item := range items {
		kinds[item.Kind.Value] = item.TelegramError.Value == "FILE_PARTS_INVALID"
	}
	if len(items) != 2 || !kinds["telegram_upload_failed"] || !kinds["part_storage_failed"] {
		t.Errorf("problems = %+v", items)
	}
}
