package fileops

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/testutil/fakedb"
)

func TestCopyOutcomeTellsAStoredFailureFromARunningCopy(t *testing.T) {
	for code, want := range map[string]error{
		"":                             catalog.ErrConflict,
		"copy_failed":                  ErrCopyFailed,
		"copy_conflict":                ErrCopyConflict,
		"copy_source_unavailable":      ErrNotFound,
		"copy_too_large":               ErrCopyTooLarge,
		"copy_destination_unavailable": lifecycle.ErrCopyDestinationUnavailable,
	} {
		operation := &sqlcgen.RemoteWriteReceipt{ID: dbtypes.UUID(uuid.New()), RowKind: "copy_operation", UserID: 1001}
		if code != "" {
			operation.TerminalAt, operation.TerminalFailureCode = dbtypes.Time(time.Now()), dbtypes.Text(code)
		}
		operation.LeaseExpiresAt = dbtypes.Time(time.Now().Add(copyLeaseTTL))
		db := &fakedb.Tx{Answer: func(name string, _ []any) any {
			if name == "LifecycleDatabaseTime" {
				return []*struct{ Now pgtype.Timestamptz }{{dbtypes.Time(time.Now())}}
			}
			return []*sqlcgen.RemoteWriteReceipt{operation}
		}}
		service := &Service{queries: sqlcgen.New(db)}
		_, err := service.copyOutcome(t.Context(), 1001, operation.ID)
		if !errors.Is(err, want) || code == "" && errors.Is(err, ErrCopyConflict) {
			t.Errorf("%q: copyOutcome() error = %v, want %v", code, err, want)
		}
	}
}

func TestCopyOutcomeEndsACopyWhoseLeaseEndedLongAgo(t *testing.T) {
	// The clock of the database decides, and it is far from the clock of this process.
	now := time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)
	fileID := dbtypes.UUID(uuid.New())
	leaseEnded := func(ago time.Duration) sqlcgen.RemoteWriteReceipt {
		return sqlcgen.RemoteWriteReceipt{ID: dbtypes.UUID(uuid.New()), RowKind: "copy_operation", UserID: 1001, ResultFileID: fileID, LeaseExpiresAt: dbtypes.Time(now.Add(-ago))}
	}
	published, terminal := leaseEnded(time.Hour), leaseEnded(time.Hour)
	published.PublishedAt = dbtypes.Time(now)
	terminal.TerminalAt, terminal.TerminalFailureCode = dbtypes.Time(now), dbtypes.Text("copy_conflict")
	for name, tc := range map[string]struct {
		seen, locked sqlcgen.RemoteWriteReceipt
		want         error
	}{
		"running":                         {leaseEnded(-time.Second), leaseEnded(time.Hour), catalog.ErrConflict},
		"inside the margin":               {leaseEnded(copyEndMargin - time.Second), leaseEnded(time.Hour), catalog.ErrConflict},
		"after the margin":                {leaseEnded(copyEndMargin + time.Second), leaseEnded(copyEndMargin + time.Second), ErrCopyFailed},
		"renewed after the first read":    {leaseEnded(time.Hour), leaseEnded(-time.Second), catalog.ErrConflict},
		"published after the first read":  {leaseEnded(time.Hour), published, nil},
		"terminated after the first read": {leaseEnded(time.Hour), terminal, ErrCopyConflict},
	} {
		db := &fakedb.Tx{Answer: func(query string, _ []any) any {
			switch query {
			case "GetRemoteWriteReceipt":
				return []*sqlcgen.RemoteWriteReceipt{&tc.seen}
			case "LockCopyOperation":
				return []*sqlcgen.RemoteWriteReceipt{&tc.locked}
			case "LifecycleDatabaseTime":
				return []*struct{ Now pgtype.Timestamptz }{{dbtypes.Time(now)}}
			case "GetFileForUser":
				return []*sqlcgen.File{{ID: fileID, UserID: 1001, Status: sqlcgen.FileStatusActive}}
			}
			t.Errorf("%s: a repeat must not run %s", name, query)
			return nil
		}}
		service := &Service{queries: sqlcgen.New(db)}
		file, err := service.copyOutcome(t.Context(), 1001, tc.seen.ID)
		if !errors.Is(err, tc.want) || tc.want == nil && (file == nil || file.ID != fileID) {
			t.Errorf("%s: copyOutcome() = %v, %v, want error %v", name, file, err, tc.want)
		}
	}
}
