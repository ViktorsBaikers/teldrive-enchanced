package fileops

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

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
		db := &fakedb.Tx{Answer: func(string, []any) any { return []*sqlcgen.RemoteWriteReceipt{operation} }}
		service := &Service{queries: sqlcgen.New(db)}
		_, err := service.copyOutcome(t.Context(), 1001, operation.ID)
		if !errors.Is(err, want) || code == "" && errors.Is(err, ErrCopyConflict) {
			t.Errorf("%q: copyOutcome() error = %v, want %v", code, err, want)
		}
	}
}
