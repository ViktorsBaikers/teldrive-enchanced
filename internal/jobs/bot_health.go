package jobs

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const BotHealthKind = "teldrive_check_bot_health"

type BotHealthArgs struct{}

func (BotHealthArgs) Kind() string { return BotHealthKind }

func (BotHealthArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: CleanupQueue, MaxAttempts: 1, Priority: 3, UniqueOpts: river.UniqueOpts{ByArgs: true}}
}

type BotHealthWorker struct {
	river.WorkerDefaults[BotHealthArgs]
	queries *sqlcgen.Queries
	bots    *bots.Service
	lister  telegramstore.DocumentMessageLister
	blocks  BlockChecker
}

// NewBotHealthWorker also asks again for lost messages and damaged blocks; without a lister and blocks it
// only checks the bots.
func NewBotHealthWorker(pool *pgxpool.Pool, service *bots.Service, lister telegramstore.DocumentMessageLister, blocks BlockChecker) *BotHealthWorker {
	return &BotHealthWorker{queries: sqlcgen.New(pool), bots: service, lister: lister, blocks: blocks}
}

func (*BotHealthWorker) Timeout(*river.Job[BotHealthArgs]) time.Duration {
	return 2 * time.Hour
}

func (w *BotHealthWorker) Work(ctx context.Context, _ *river.Job[BotHealthArgs]) error {
	if w == nil || w.queries == nil || w.bots == nil {
		return ErrRuntimeNotConfigured
	}
	var userID, botID int64
	failures := 0
	for {
		rows, err := w.queries.ListBotsForHealthCheck(ctx, sqlcgen.ListBotsForHealthCheckParams{
			AfterUserID: userID, AfterBotID: botID, PageSize: 100,
		})
		if err != nil {
			return fmt.Errorf("list bots for health check: %w", err)
		}
		if len(rows) == 0 {
			break
		}
		for _, row := range rows {
			checkCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			err := w.bots.CheckHealth(checkCtx, row.UserID, row.BotID)
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				failures++
			}
			userID, botID = row.UserID, row.BotID
		}
	}
	if w.lister != nil {
		if err := recheckLostParts(ctx, w.queries, w.lister); err != nil {
			slog.LogAttrs(ctx, slog.LevelWarn, "lost_parts.recheck_failed", logging.ErrorAttrs(err)...)
		}
	}
	if w.blocks != nil {
		if err := recheckDamagedParts(ctx, w.queries, w.blocks); err != nil {
			slog.LogAttrs(ctx, slog.LevelWarn, "lost_parts.recheck_failed", logging.ErrorAttrs(err)...)
		}
	}
	if failures > 0 {
		return fmt.Errorf("%d bot health checks were inconclusive", failures)
	}
	return nil
}
