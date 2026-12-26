//go:build integration

package lifecycle_test

import (
	"testing"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

func TestRestoredMessagesStayUntilTheWorkersAreReleased(t *testing.T) {
	checkRestoredMessagesStay(t, newLedger(t))
}

func checkRestoredMessagesStay(t *testing.T, f *ledgerFixture) {
	ctx := t.Context()
	restored := receipt(t, f, 9001, 71)
	if _, err := f.pool.Exec(ctx, "INSERT INTO restore_hold(copied_at) VALUES (now())"); err != nil {
		t.Fatal(err)
	}
	own := receipt(t, f, 9001, 72)
	ids := []uuid.UUID{restored, own}
	for _, id := range ids {
		abandon(t, f, id)
		stage(t, f, id)
	}
	check := func(want ...string) {
		t.Helper()
		if err := f.svc.Recover(ctx, 1001, ids); err != nil {
			t.Fatal(err)
		}
		for i, id := range ids {
			if row, err := sqlcgen.New(f.pool).GetRemoteWriteReceipt(ctx, dbtypes.UUID(id)); err != nil || row.State != want[i] {
				t.Fatalf("receipt %d is %s, want %s: %v", i, row.State, want[i], err)
			}
		}
	}
	check("cleanup_pending", "deleted")
	if _, err := f.pool.Exec(ctx, "DELETE FROM restore_hold"); err != nil {
		t.Fatal(err)
	}
	check("deleted", "deleted")
}
