package fileops

import (
	"errors"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestCopyConflictNeverReplacesTheSource(t *testing.T) {
	source, child, other := uuid.New(), uuid.New(), uuid.New()
	for name, tc := range map[string]struct {
		conflict, subtree uuid.UUID
		kind              sqlcgen.FileKind
		refused           bool
	}{
		"the source itself":        {source, source, sqlcgen.FileKindFolder, true},
		"a part of the source":     {child, child, sqlcgen.FileKindFolder, true},
		"a folder with the source": {other, source, sqlcgen.FileKindFolder, true},
		"a file for a folder":      {other, other, sqlcgen.FileKindFile, true},
		"another folder":           {other, other, sqlcgen.FileKindFolder, false},
	} {
		t.Run(name, func(t *testing.T) {
			pool := onepool.New(t, map[string]any{
				"ListActiveDestinationEntries": &sqlcgen.ListActiveDestinationEntriesRow{ID: dbtypes.UUID(tc.conflict), Name: "same", Kind: tc.kind},
				"ListLifecycleSubtreeIDs":      &struct{ ID pgtype.UUID }{dbtypes.UUID(tc.subtree)},
			})
			nodes := []treeNode{
				{File: sqlcgen.File{ID: dbtypes.UUID(source), Kind: sqlcgen.FileKindFolder}},
				{File: sqlcgen.File{ID: dbtypes.UUID(child), Kind: sqlcgen.FileKindFolder}},
			}
			in := CopyInput{UserID: 1001, FileID: source, ConflictPolicy: sqlcgen.NameConflictPolicyReplace}
			conflict, replaced, err := copyConflict(t.Context(), sqlcgen.New(pool), in, "same", nodes)
			if tc.refused {
				if !errors.Is(err, ErrCopyReplacesSource) || !errors.Is(err, catalog.ErrConflict) || len(replaced) != 0 {
					t.Fatalf("copyConflict() = %v, %v", replaced, err)
				}
				return
			}
			if err != nil || conflict == nil || *conflict != tc.conflict || len(replaced) != 1 {
				t.Fatalf("copyConflict() = %v, %v, %v", conflict, replaced, err)
			}
		})
	}
}

// The source is renamed after the copy was reserved and before its tree is loaded.
func TestCopyTakesItsNameFromTheLoadedTree(t *testing.T) {
	source := uuid.New()
	pool := onepool.New(t, map[string]any{
		"ReserveCopyOperation":         emptyReceipt(),
		"GetFileForUser":               &sqlcgen.File{ID: dbtypes.UUID(source), Name: "old", Kind: sqlcgen.FileKindFolder, Status: sqlcgen.FileStatusActive},
		"LoadFileSubtree":              &sqlcgen.LoadFileSubtreeRow{ID: dbtypes.UUID(source), Name: "new", Kind: sqlcgen.FileKindFolder, Status: sqlcgen.FileStatusActive},
		"ListActiveDestinationEntries": &sqlcgen.ListActiveDestinationEntriesRow{ID: dbtypes.UUID(source), Name: "new", Kind: sqlcgen.FileKindFolder},
	})
	service := &Service{pool: pool, queries: sqlcgen.New(pool), lifecycle: lifecycle.NewService(pool, nil)}
	_, err := service.Copy(t.Context(), CopyInput{UserID: 1001, FileID: source, ConflictPolicy: sqlcgen.NameConflictPolicyReplace})
	if !errors.Is(err, ErrCopyReplacesSource) {
		t.Fatalf("Copy() error = %v, want a conflict with the entry named new", err)
	}
}

// emptyReceipt is a row of remote_write_receipts for onepool, which cannot encode a pgtype.Bool.
func emptyReceipt() any {
	fields := reflect.VisibleFields(reflect.TypeFor[sqlcgen.RemoteWriteReceipt]())
	for i := range fields {
		if fields[i].Type == reflect.TypeFor[pgtype.Bool]() {
			fields[i].Type = reflect.TypeFor[pgtype.Text]()
		}
	}
	return reflect.New(reflect.StructOf(fields)).Interface()
}
