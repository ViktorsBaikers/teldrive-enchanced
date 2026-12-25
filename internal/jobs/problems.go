package jobs

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

// Failure stands for all tasks of one kind that failed for good, or that wait for another try.
type Failure struct {
	Kind        string
	Final       bool
	Tasks       int64
	First, Last time.Time
	NextTry     time.Time // of the last task, unless Final
	LastID      int64
	LastError   string // private: it can name hosts, files and accounts
	Sources     string // the last sources of imports that failed for SourceReason
	// SourceReason is the stable name why a source of an import could not be read.
	SourceReason string
}

// Cause returns the stable name of the reason and Telegram's name for it, each if it is known.
func (f Failure) Cause() (reason, telegramError string) {
	if f.SourceReason != "" {
		return f.SourceReason, ""
	}
	if f.Kind != BotProvisionKind {
		return "", bots.StoredTelegramError(f.LastError)
	}
	if text, ok := strings.CutPrefix(f.LastError, provisionFailedText); ok {
		name, code, _ := strings.Cut(text, ": ")
		if strings.ContainsFunc(code, func(c rune) bool { return c != '_' && (c < 'A' || c > 'Z') && (c < '0' || c > '9') }) {
			code = "" // names of types
		}
		return name, code
	}
	return string(bots.ClassifyFailure(f.LastError)), bots.StoredTelegramError(f.LastError)
}

// Failures returns the failures of one user, or of all with user ID 0. A run of a bot of the viewer
// is left out if the bot itself tells how it ended, or is gone.
func (r *Runtime) Failures(ctx context.Context, userID, viewer int64) ([]Failure, error) {
	if r == nil || r.pool == nil {
		return nil, ErrRuntimeNotConfigured
	}
	user := dbtypes.Int8(userID)
	user.Valid = userID > 0
	jobTable := pgx.Identifier{r.schema, "river_job"}.Sanitize()
	receiptTable := pgx.Identifier{r.schema, "remote_write_receipts"}.Sanitize()
	botTable := pgx.Identifier{r.schema, "bots"}.Sanitize()
	rows, err := r.pool.Query(ctx, `SELECT kind, state = 'discarded', count(*), min(failed_at), max(failed_at),
 (array_agg(scheduled_at ORDER BY failed_at DESC, id))[1], (array_agg(id ORDER BY failed_at DESC, id))[1],
 (array_agg(failure ORDER BY failed_at DESC, id))[1],
 COALESCE(array_to_string((array_agg(name ORDER BY failed_at DESC, id))[1:3], ', '), ''), COALESCE(source_reason, '')
FROM (
 SELECT id, kind, state::text AS state, scheduled_at, COALESCE(finalized_at, attempted_at, created_at) AS failed_at,
  COALESCE(errors[array_upper(errors, 1)]->>'error', '') AS failure, metadata->>'description' AS name,
  substring(errors[array_upper(errors, 1)]->>'error' FROM '^`+sourceFailedText+`([a-z_]+): ') AS source_reason
 FROM `+jobTable+`
 WHERE state IN ('discarded', 'retryable') AND kind <> $2
  AND ($1::bigint IS NULL OR COALESCE(args->>'user_id', metadata->>'user_id') = $1::text)
  AND NOT (kind = $3 AND metadata ? 'bot_id' AND COALESCE(args->>'user_id', metadata->>'user_id') = $4::bigint::text AND NOT EXISTS (
   SELECT FROM `+botTable+` AS bot
   WHERE bot.user_id = $4 AND bot.bot_id = (metadata->>'bot_id')::bigint
    AND COALESCE((bot.provision_report->>'at')::timestamptz < attempted_at, true)))
 UNION ALL
 SELECT job_id, $2, 'discarded', max(updated_at), max(updated_at), '', NULL, NULL
 FROM `+receiptTable+`
 WHERE job_id IS NOT NULL AND ($1::bigint IS NULL OR user_id = $1::bigint)
  AND state IN ('unresolved', 'exhausted')
 GROUP BY user_id, job_id
) AS task GROUP BY kind, state, source_reason`, user, ReceiptCleanupKind, BotProvisionKind, viewer)
	if err != nil {
		return nil, fmt.Errorf("list failed tasks: %w", err)
	}
	failures, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Failure, error) {
		var f Failure
		err := row.Scan(&f.Kind, &f.Final, &f.Tasks, &f.First, &f.Last, &f.NextTry, &f.LastID, &f.LastError, &f.Sources, &f.SourceReason)
		return f, err
	})
	if err != nil {
		return nil, fmt.Errorf("list failed tasks: %w", err)
	}
	return failures, nil
}

// OpenRun is a run of a bot that is not finished.
type OpenRun struct {
	JobID   int64
	NextTry time.Time // zero while it is running or about to
}

// OpenBotRuns returns the newest open run of each bot of a user.
func (r *Runtime) OpenBotRuns(ctx context.Context, userID int64) (map[int64]OpenRun, error) {
	if r == nil || r.pool == nil {
		return nil, ErrRuntimeNotConfigured
	}
	rows, err := r.pool.Query(ctx, `SELECT (metadata->>'bot_id')::bigint, id, CASE WHEN state IN ('retryable', 'scheduled') THEN scheduled_at END
FROM `+pgx.Identifier{r.schema, "river_job"}.Sanitize()+`
WHERE kind = $1 AND state IN ('available', 'pending', 'running', 'retryable', 'scheduled')
 AND metadata ? 'bot_id' AND metadata->>'user_id' = $2::bigint::text
ORDER BY id`, BotProvisionKind, userID)
	if err != nil {
		return nil, fmt.Errorf("list open bot runs: %w", err)
	}
	runs := make(map[int64]OpenRun)
	var botID int64
	var run OpenRun
	var next pgtype.Timestamptz
	if _, err := pgx.ForEachRow(rows, []any{&botID, &run.JobID, &next}, func() error {
		run.NextTry = next.Time
		runs[botID] = run
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list open bot runs: %w", err)
	}
	return runs, nil
}
