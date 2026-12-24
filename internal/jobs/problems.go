package jobs

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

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
}

// Failures returns the failures of one user, or of all with user ID 0.
func (r *Runtime) Failures(ctx context.Context, userID int64) ([]Failure, error) {
	if r == nil || r.pool == nil {
		return nil, ErrRuntimeNotConfigured
	}
	user := dbtypes.Int8(userID)
	user.Valid = userID > 0
	jobTable := pgx.Identifier{r.schema, "river_job"}.Sanitize()
	receiptTable := pgx.Identifier{r.schema, "remote_write_receipts"}.Sanitize()
	rows, err := r.pool.Query(ctx, `SELECT kind, state = 'discarded', count(*), min(failed_at), max(failed_at),
 (array_agg(scheduled_at ORDER BY failed_at DESC, id))[1], (array_agg(id ORDER BY failed_at DESC, id))[1],
 (array_agg(failure ORDER BY failed_at DESC, id))[1]
FROM (
 SELECT id, kind, state::text AS state, scheduled_at, COALESCE(finalized_at, attempted_at, created_at) AS failed_at,
  COALESCE(errors[array_upper(errors, 1)]->>'error', '') AS failure
 FROM `+jobTable+`
 WHERE state IN ('discarded', 'retryable') AND kind <> $2
  AND ($1::bigint IS NULL OR COALESCE(args->>'user_id', metadata->>'user_id') = $1::text)
 UNION ALL
 SELECT job_id, $2, 'discarded', max(updated_at), max(updated_at), ''
 FROM `+receiptTable+`
 WHERE job_id IS NOT NULL AND ($1::bigint IS NULL OR user_id = $1::bigint)
  AND state IN ('unresolved', 'exhausted')
 GROUP BY user_id, job_id
) AS task GROUP BY kind, state`, user, ReceiptCleanupKind)
	if err != nil {
		return nil, fmt.Errorf("list failed tasks: %w", err)
	}
	failures, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Failure, error) {
		var f Failure
		err := row.Scan(&f.Kind, &f.Final, &f.Tasks, &f.First, &f.Last, &f.NextTry, &f.LastID, &f.LastError)
		return f, err
	})
	if err != nil {
		return nil, fmt.Errorf("list failed tasks: %w", err)
	}
	return failures, nil
}
