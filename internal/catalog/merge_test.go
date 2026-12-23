package catalog

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/testutil/fakedb"
)

// tree answers the queries of a merge from a list of files in memory.
type tree []*sqlcgen.File

func (tr *tree) add(parent pgtype.UUID, name string, kind sqlcgen.FileKind) *sqlcgen.File {
	file := &sqlcgen.File{ID: dbtypes.UUID(uuid.New()), UserID: 1001, ParentID: parent, Name: name, Kind: kind, Status: sqlcgen.FileStatusActive}
	*tr = append(*tr, file)
	return file
}

func (tr *tree) find(id pgtype.UUID) *sqlcgen.File {
	for _, file := range *tr {
		if file.ID == id && file.Status == sqlcgen.FileStatusActive {
			return file
		}
	}
	return nil
}

func (tr *tree) answer(name string, args []any) any {
	switch name {
	case "LockActiveDestinationEntries":
		var rows []*sqlcgen.LockActiveDestinationEntriesRow
		for _, file := range *tr {
			if file.ParentID == args[1].(pgtype.UUID) && file.Status == sqlcgen.FileStatusActive {
				rows = append(rows, &sqlcgen.LockActiveDestinationEntriesRow{ID: file.ID, Name: file.Name})
			}
		}
		return rows
	case "LockActiveFiles":
		var rows []*sqlcgen.File
		for _, id := range args[1].([]pgtype.UUID) {
			if file := tr.find(id); file != nil {
				copied := *file
				rows = append(rows, &copied)
			}
		}
		return rows
	case "ListFileAncestorIDs":
		var rows []*struct{ ID pgtype.UUID }
		for file := tr.find(args[0].(pgtype.UUID)); file != nil; file = tr.find(file.ParentID) {
			rows = append(rows, &struct{ ID pgtype.UUID }{file.ID})
		}
		return rows
	case "MoveFilesWithNames":
		var rows []*sqlcgen.File
		for i, id := range args[3].([]pgtype.UUID) {
			file := tr.find(id)
			file.ParentID, file.Name = args[0].(pgtype.UUID), args[4].([]string)[i]
			copied := *file
			rows = append([]*sqlcgen.File{&copied}, rows...)
		}
		return rows
	}
	return nil
}

func (tr *tree) merge(t *testing.T, parent *sqlcgen.File, policy string, sources ...*sqlcgen.File) ([]*sqlcgen.File, *fakedb.Tx, error) {
	t.Helper()
	db := &fakedb.Tx{Answer: tr.answer}
	requested := map[uuid.UUID]struct{}{}
	for _, source := range sources {
		requested[uuid.UUID(source.ID.Bytes)] = struct{}{}
	}
	retire := func(ids []uuid.UUID) error {
		db.TraceQueryStart(t.Context(), nil, pgx.TraceQueryStartData{SQL: "-- name: retire "})
		for _, id := range ids {
			tr.find(dbtypes.UUID(id)).Status = sqlcgen.FileStatusTrashed
		}
		return nil
	}
	parentID := uuid.UUID(parent.ID.Bytes)
	var invalidated []uuid.UUID
	moved, err := moveAndMerge(t.Context(), sqlcgen.New(db), 1001, sources, &parentID, policy, requested, map[uuid.UUID]map[string]uuid.UUID{}, &invalidated, retire, 0)
	return moved, db, err
}

func TestMergeOfALargeFolderNeedsFewQueries(t *testing.T) {
	const files = 1000
	for policy, colliding := range map[string]int{"replace": 300, "skip": 300} {
		t.Run(policy, func(t *testing.T) {
			var tr tree
			from, to := tr.add(pgtype.UUID{}, "from", sqlcgen.FileKindFolder), tr.add(pgtype.UUID{}, "to", sqlcgen.FileKindFolder)
			source, target := tr.add(from.ID, "same", sqlcgen.FileKindFolder), tr.add(to.ID, "same", sqlcgen.FileKindFolder)
			incoming, occupants := make([]*sqlcgen.File, files), make([]*sqlcgen.File, colliding)
			for i := range incoming {
				incoming[i] = tr.add(source.ID, fmt.Sprint(i), sqlcgen.FileKindFile)
			}
			for i := range occupants {
				occupants[i] = tr.add(target.ID, fmt.Sprint(i), sqlcgen.FileKindFile)
			}
			single := tr.add(from.ID, "single", sqlcgen.FileKindFile)
			moved, db, err := tr.merge(t, to, policy, single, source)
			if err != nil {
				t.Fatal(err)
			}
			if len(moved) != 2 || moved[0].ID != single.ID || moved[0].ParentID != to.ID || moved[1].ID != target.ID {
				t.Fatalf("moved = %v", moved)
			}
			for i, file := range incoming {
				want := target.ID
				if policy == "skip" && i < colliding {
					want = source.ID
				}
				if file.ParentID != want || file.Name != fmt.Sprint(i) || file.Status != sqlcgen.FileStatusActive {
					t.Fatalf("file %d = %+v", i, file)
				}
			}
			for i, file := range occupants {
				if (file.Status == sqlcgen.FileStatusTrashed) != (policy == "replace") {
					t.Fatalf("occupant %d is %s", i, file.Status)
				}
			}
			if (source.Status == sqlcgen.FileStatusTrashed) != (policy == "replace") {
				t.Fatalf("emptied folder is %s", source.Status)
			}
			total := 0
			for _, n := range db.Take() {
				total += n
			}
			if total > 20 {
				t.Fatalf("%d queries for %d files", total, files)
			}
		})
	}
}

func TestMergeRefusesTwoSourcesWithOneName(t *testing.T) {
	for _, occupied := range []bool{false, true} {
		var tr tree
		a, b, to := tr.add(pgtype.UUID{}, "a", sqlcgen.FileKindFolder), tr.add(pgtype.UUID{}, "b", sqlcgen.FileKindFolder), tr.add(pgtype.UUID{}, "to", sqlcgen.FileKindFolder)
		if occupied {
			tr.add(to.ID, "same", sqlcgen.FileKindFile)
		}
		if _, _, err := tr.merge(t, to, "replace", tr.add(a.ID, "same", sqlcgen.FileKindFile), tr.add(b.ID, "same", sqlcgen.FileKindFile)); !errors.Is(err, ErrConflict) {
			t.Fatalf("occupied=%t: error = %v", occupied, err)
		}
	}
}

func TestMergeMovesAnEntryOutBeforeItsFolderIsMerged(t *testing.T) {
	for i, policy := range []string{"replace", "replace", "skip", "skip"} {
		var tr tree
		to, other := tr.add(pgtype.UUID{}, "to", sqlcgen.FileKindFolder), tr.add(pgtype.UUID{}, "other", sqlcgen.FileKindFolder)
		target, source := tr.add(to.ID, "a", sqlcgen.FileKindFolder), tr.add(other.ID, "a", sqlcgen.FileKindFolder)
		leaving, arriving := tr.add(target.ID, "c", sqlcgen.FileKindFile), tr.add(source.ID, "c", sqlcgen.FileKindFile)
		selected := []*sqlcgen.File{leaving, source}
		if i%2 == 1 {
			slices.Reverse(selected)
		}
		if _, _, err := tr.merge(t, to, policy, selected...); err != nil {
			t.Fatalf("%s: %v", policy, err)
		}
		if leaving.ParentID != to.ID || arriving.ParentID != target.ID || leaving.Status != sqlcgen.FileStatusActive || arriving.Status != sqlcgen.FileStatusActive {
			t.Fatalf("%s: leaving = %+v, arriving = %+v", policy, leaving, arriving)
		}
	}
}
