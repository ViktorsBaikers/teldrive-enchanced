package jobs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
)

const (
	PurgeSweepKind = "teldrive_purge_pending_files"
	PurgeQueue     = SweepQueue
)

// inFlightPause is the wait for another worker that is deleting the same messages.
const inFlightPause = 2 * time.Second

var ErrPurgeNotConfigured = errors.New("pending-file purge worker is not configured")

// PurgeSweepOutput bounds diagnostics independently of the number of failed owners.
type PurgeSweepOutput struct {
	Cutoff        time.Time `json:"cutoff"`
	Pages         int       `json:"pages"`
	Roots         int       `json:"roots"`
	OwnerBatches  int       `json:"owner_batches"`
	FailedBatches int       `json:"failed_batches"`
	Incomplete    bool      `json:"incomplete"`
	Rerun         bool      `json:"rerun"`
}

type purgeSweepFailure struct {
	count    int
	first    error
	last     error
	inFlight bool
}

func (f *purgeSweepFailure) add(err error) {
	if lifecycle.OnlyInFlight(err) {
		f.inFlight = true
		return
	}
	if err != nil {
		f.count++
		if f.first == nil {
			f.first = err
		}
		f.last = err
	}
}

func (f *purgeSweepFailure) err() error {
	if f.first == nil {
		return nil
	}
	if f.count == 1 {
		return fmt.Errorf("purge sweep incomplete: failed_batches=1: %w", f.first)
	}
	return fmt.Errorf("purge sweep incomplete: failed_batches=%d: %w", f.count, errors.Join(f.first, f.last))
}

// finish ends a complete pass. Without a failure it comes back for the messages that another worker is deleting.
func (f *purgeSweepFailure) finish(output *PurgeSweepOutput) error {
	output.FailedBatches = f.count
	if f.first == nil && f.inFlight {
		output.Rerun = true
		return river.JobSnooze(inFlightPause)
	}
	return f.err()
}

func validPurgeCursor(created pgtype.Timestamptz, id pgtype.UUID, cutoff pgtype.Timestamptz, afterCreated pgtype.Timestamptz, afterID pgtype.UUID) bool {
	if !created.Valid || !id.Valid || id.Bytes == [16]byte{} || created.Time.After(cutoff.Time) {
		return false
	}
	return !afterCreated.Valid || created.Time.After(afterCreated.Time) ||
		(created.Time.Equal(afterCreated.Time) && bytes.Compare(id.Bytes[:], afterID.Bytes[:]) > 0)
}

type PurgeService interface {
	Purge(context.Context, int64, uuid.UUID) error
	PurgeMany(context.Context, int64, []uuid.UUID) error
	PurgeExpired(ctx context.Context, userID int64, fileIDs []uuid.UUID, deletedBefore time.Time) error
}

type PurgeSweepArgs struct{}

// sweepUniqueOpts coalesces equal requests while one is queued or running; River
// rejects a ByState without running. A finished job does not block the next one.
func sweepUniqueOpts() river.UniqueOpts {
	return river.UniqueOpts{ByArgs: true, ByState: []rivertype.JobState{
		rivertype.JobStateAvailable, rivertype.JobStatePending, rivertype.JobStateRunning,
		rivertype.JobStateScheduled, rivertype.JobStateRetryable,
	}}
}

func (PurgeSweepArgs) Kind() string { return PurgeSweepKind }

func (PurgeSweepArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: PurgeQueue, MaxAttempts: 3, Priority: 1, UniqueOpts: sweepUniqueOpts()}
}

type PendingFilePurgeWorker struct {
	river.WorkerDefaults[PurgeSweepArgs]
	pool    *pgxpool.Pool
	queries *sqlcgen.Queries
	service PurgeService
}

func NewPendingFilePurgeWorker(pool *pgxpool.Pool, service PurgeService) *PendingFilePurgeWorker {
	return &PendingFilePurgeWorker{pool: pool, queries: sqlcgen.New(pool), service: service}
}

func (w *PendingFilePurgeWorker) Timeout(*river.Job[PurgeSweepArgs]) time.Duration {
	return 2 * time.Hour
}

func (w *PendingFilePurgeWorker) Work(ctx context.Context, job *river.Job[PurgeSweepArgs]) (workErr error) {
	output := PurgeSweepOutput{}
	defer func() {
		output.Incomplete = (workErr != nil && !output.Rerun) || output.FailedBatches > 0
		workErr = errors.Join(workErr, recordCleanupOutput(ctx, job != nil && job.JobRow != nil, output))
	}()
	if w == nil || w.pool == nil || w.service == nil {
		return ErrPurgeNotConfigured
	}
	cutoff, err := w.queries.GetCleanupSweepCutoff(ctx)
	if err != nil {
		return fmt.Errorf("read pending purge cutoff: %w", err)
	}
	if !cutoff.Valid {
		return errors.New("invalid pending purge cutoff")
	}
	output.Cutoff = cutoff.Time
	params := sqlcgen.ListDeletionPendingRootsParams{PassCutoff: cutoff}
	var failures purgeSweepFailure
	attempted := make(map[uuid.UUID]struct{})
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(failures.err(), err)
		}
		rows, err := w.queries.ListDeletionPendingRoots(ctx, params)
		output.Pages++
		if err != nil {
			return errors.Join(failures.err(), fmt.Errorf("list deletion-pending roots: %w", err))
		}
		if len(rows) == 0 {
			break
		}
		byUser := make(map[int64][]uuid.UUID)
		created, id := params.AfterCreatedAt, params.AfterID
		for _, item := range rows {
			if item.UserID <= 0 || !validPurgeCursor(item.CreatedAt, item.FileID, cutoff, created, id) {
				return errors.Join(failures.err(), errors.New("invalid deletion-pending root cursor"))
			}
			created, id = item.CreatedAt, item.FileID
			byUser[item.UserID] = append(byUser[item.UserID], uuid.UUID(item.FileID.Bytes))
			attempted[uuid.UUID(item.FileID.Bytes)] = struct{}{}
		}
		output.Roots += len(rows)
		for _, userID := range slices.Sorted(maps.Keys(byUser)) {
			if err := ctx.Err(); err != nil {
				return errors.Join(failures.err(), err)
			}
			output.OwnerBatches++
			failures.add(w.service.PurgeMany(ctx, userID, byUser[userID]))
			output.FailedBatches = failures.count
		}
		params.AfterCreatedAt, params.AfterID = created, id
		if len(rows) < 1000 {
			break
		}
	}
	// Probe even after failed batches: a final failing attempt would otherwise discard the job
	// and strand roots that arrived behind the cursor until the next periodic sweep.
	arrived, err := w.workArrived(ctx, attempted)
	if err != nil {
		return errors.Join(failures.err(), err)
	}
	if arrived {
		// Snoozing keeps the job unique (scheduled), so purges requested meanwhile stay coalesced into this re-run.
		output.Rerun = true
		return river.JobSnooze(0)
	}
	return failures.finish(&output)
}

// workArrived reports a deletion-pending root this pass did not attempt, such as one
// marked behind the cursor mid-sweep. Excluding attempted roots bounds re-runs to new work.
func (w *PendingFilePurgeWorker) workArrived(ctx context.Context, attempted map[uuid.UUID]struct{}) (bool, error) {
	cutoff, err := w.queries.GetCleanupSweepCutoff(ctx)
	if err != nil {
		return false, fmt.Errorf("read pending purge probe cutoff: %w", err)
	}
	params := sqlcgen.ListDeletionPendingRootsParams{PassCutoff: cutoff}
	for {
		rows, err := w.queries.ListDeletionPendingRoots(ctx, params)
		if err != nil {
			return false, fmt.Errorf("probe deletion-pending roots: %w", err)
		}
		for _, item := range rows {
			if _, ok := attempted[uuid.UUID(item.FileID.Bytes)]; !ok {
				return true, nil
			}
		}
		if len(rows) < 1000 {
			return false, nil
		}
		last := rows[len(rows)-1]
		params.AfterCreatedAt, params.AfterID = last.CreatedAt, last.FileID
	}
}
