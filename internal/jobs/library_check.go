package jobs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	LibraryCheckKind = "library_check"
	// CheckQueue keeps a check of hours away from the purge and the orphan clean-up.
	CheckQueue = "checks"

	libraryCheckReportEvery = 5 * time.Second
)

var ErrLibraryCheckRunning = errors.New("a library check of this user is waiting or running")

type LibraryCheckArgs struct {
	UserID int64 `json:"user_id"`
}

func (LibraryCheckArgs) Kind() string { return LibraryCheckKind }

func (LibraryCheckArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: CheckQueue, MaxAttempts: 3, Priority: 3, UniqueOpts: sweepUniqueOpts()}
}

// LibraryCheckOutput has no names: the Storage page shows the files. It is written while the check
// runs as well, then without CompletedAt.
type LibraryCheckOutput struct {
	Channels       int        `json:"channels"`
	ChannelsDone   int        `json:"channelsDone"`
	FailedChannels int        `json:"failedChannels"`
	Parts          int64      `json:"parts"` // that Teldrive knows of
	Scanned        int        `json:"scanned"`
	Lost           int        `json:"lost"`
	Found          int        `json:"found"`
	BrokenFiles    int        `json:"brokenFiles"`
	Incomplete     bool       `json:"incomplete"`
	CompletedAt    *time.Time `json:"completedAt,omitempty"`
}

// LibraryCheckWorker gets no lifecycle policy, so it has nothing to delete with.
type LibraryCheckWorker struct {
	river.WorkerDefaults[LibraryCheckArgs]
	queries *sqlcgen.Queries
	lister  telegramstore.DocumentMessageLister
}

func NewLibraryCheckWorker(pool *pgxpool.Pool, lister telegramstore.DocumentMessageLister) *LibraryCheckWorker {
	return &LibraryCheckWorker{queries: sqlcgen.New(pool), lister: lister}
}

func (*LibraryCheckWorker) Timeout(*river.Job[LibraryCheckArgs]) time.Duration {
	return 4 * time.Hour
}

func (w *LibraryCheckWorker) Work(ctx context.Context, job *river.Job[LibraryCheckArgs]) (workErr error) {
	if job.Args.UserID <= 0 {
		return river.JobCancel(errors.New("library check without a user"))
	}
	channels, err := w.queries.ListChannelsForOrphanCleanup(ctx)
	if err != nil {
		return fmt.Errorf("list channels for library check: %w", err)
	}
	channels = slices.DeleteFunc(channels, func(channel *sqlcgen.Channel) bool { return channel.UserID != job.Args.UserID })
	var parts int64
	for _, channel := range channels {
		count, err := w.queries.CountChannelStoredMessages(ctx, channel.ChannelID)
		if err != nil {
			return fmt.Errorf("count channel parts: %w", err)
		}
		parts += count
	}
	sweep := channelSweep{
		OrphanCleanupOutput: &OrphanCleanupOutput{}, queries: w.queries,
		lister:      &repeatingLister{DocumentMessageLister: w.lister, task: LibraryCheckKind},
		refusalEnds: true,
	}
	output := func() LibraryCheckOutput {
		return LibraryCheckOutput{
			Channels: len(channels), ChannelsDone: sweep.done, FailedChannels: sweep.FailedChannels,
			Parts: parts, Scanned: sweep.Scanned, Lost: sweep.lost, Found: sweep.found, BrokenFiles: sweep.BrokenTotal,
		}
	}
	defer func() {
		result, now := output(), time.Now().UTC()
		result.Incomplete, result.CompletedAt = workErr != nil, &now
		workErr = errors.Join(workErr, recordCleanupOutput(ctx, job.JobRow != nil, result))
	}()
	if client, err := river.ClientFromContextSafely[pgx.Tx](ctx); err == nil && job.JobRow != nil {
		var reported time.Time
		sweep.progress = func() {
			if time.Since(reported) < libraryCheckReportEvery {
				return
			}
			reported = time.Now()
			if _, err := client.JobUpdate(ctx, job.ID, &river.JobUpdateParams{Output: output()}); err != nil {
				slog.DebugContext(ctx, "library check progress not recorded", "error", err)
			}
		}
		sweep.progress()
	}
	return sweep.run(ctx, channels)
}
