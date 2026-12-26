package catalog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestRestoreNeedsOneConnection(t *testing.T) {
	id := uuid.New()
	pool := onepool.New(t, map[string]any{"GetFileForUser": &sqlcgen.File{
		ID: dbtypes.UUID(id), UserID: 1001, Name: "file", Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive,
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := NewService(pool, nil).Restore(ctx, 1001, id); !errors.Is(err, ErrNotFound) {
		t.Errorf("Restore of an active file = %v", err)
	}
}
