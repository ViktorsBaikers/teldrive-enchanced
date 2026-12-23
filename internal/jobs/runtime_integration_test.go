//go:build integration

package jobs_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	fixture "github.com/tgdrive/teldrive/v2/internal/testutil/lifecycle"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestRuntimeInsertStartAndStopAgainstRealPostgres(t *testing.T) {
	db := testpostgres.New(t)
	storage := &cleanupStorage{
		Storage: fixture.NewStorage(t, []fixture.ChannelScope{
			{ChannelID: 9001, Actors: []int64{1001}},
		}),
	}
	policy := lifecycle.NewService(db.Pool, storage)
	runtime, err := jobs.NewRuntime(db.Pool, storage, policy)
	if err != nil {
		t.Fatalf("NewRuntime() error = %v", err)
	}
	if err := policy.BindReceiptEnqueuer(runtime); err != nil {
		t.Fatalf("BindReceiptEnqueuer() error = %v", err)
	}
	ctx := context.Background()
	if err := runtime.InsertCleanup(ctx); err != nil {
		t.Fatalf("InsertCleanup() error = %v", err)
	}
	var count int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM river_job WHERE kind = $1", jobs.CleanupSweepKind).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("cleanup jobs = %d, want 1", count)
	}
	if err := runtime.Start(ctx); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if err := runtime.Start(ctx); err != nil {
		t.Fatalf("second Start() error = %v", err)
	}
	if err := runtime.Stop(ctx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	if err := runtime.Stop(ctx); err != nil {
		t.Fatalf("second Stop() error = %v", err)
	}
}

type failedJobLines chan string

func (lines failedJobLines) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "job_kind=teldrive_no_such_kind") || strings.Contains(string(p), "Unhandled job kind") {
		lines <- string(p)
	}
	return len(p), nil
}

func TestRuntimeLogsAFailedJobOnce(t *testing.T) {
	lines := make(failedJobLines, 10)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(lines, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	db := testpostgres.New(t)
	storage := &cleanupStorage{Storage: fixture.NewStorage(t, []fixture.ChannelScope{{ChannelID: 9001, Actors: []int64{1001}}})}
	policy := lifecycle.NewService(db.Pool, storage)
	runtime, err := jobs.NewRuntime(db.Pool, storage, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := policy.BindReceiptEnqueuer(runtime); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO river_job (kind, args, queue, max_attempts) VALUES ('teldrive_no_such_kind', '{}', $1, 1)", jobs.CleanupQueue); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Start(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case line := <-lines:
		for _, want := range []string{"level=ERROR", "msg=job.failed", "job_id=", "queue=" + jobs.CleanupQueue, "attempt=1", "UnknownJobKindError"} {
			if !strings.Contains(line, want) {
				t.Errorf("log lacks %s: %s", want, line)
			}
		}
	case <-time.After(30 * time.Second):
		t.Error("the failed job is not in the log")
	}
	if err := runtime.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if len(lines) > 0 {
		t.Errorf("a second line for the same failure: %s", <-lines)
	}
}
