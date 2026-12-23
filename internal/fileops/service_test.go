package fileops

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

func TestServiceValidationAndUUIDConversion(t *testing.T) {
	t.Parallel()
	if _, err := NewService(nil, nil, nil, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewService() error = %v", err)
	}
	s := &Service{}
	if _, err := s.Copy(context.Background(), CopyInput{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Copy() error = %v", err)
	}
	if err := s.Purge(context.Background(), 0, uuid.Nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Purge() error = %v", err)
	}

	if _, err := s.CleanTrash(context.Background(), 0); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("CleanTrash() error = %v", err)
	}
	ids := []uuid.UUID{uuid.New(), uuid.New()}
	converted := pgUUIDs(ids)
	if len(converted) != len(ids) {
		t.Fatalf("pgUUIDs() length = %d", len(converted))
	}
	for index, id := range ids {
		if !converted[index].Valid || uuid.UUID(converted[index].Bytes) != id {
			t.Fatalf("pgUUIDs()[%d] = %#v", index, converted[index])
		}
	}
}

func TestPurgeBatchesKeepParentsFirstAndBounded(t *testing.T) {
	t.Parallel()
	folder, nested, other, big := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	rows := []*sqlcgen.ListPurgeEntriesRow{
		{ID: dbtypes.UUID(nested), ParentID: dbtypes.UUID(folder)},
		{ID: dbtypes.UUID(folder), ParentID: dbtypes.UUID(uuid.New())},
		{ID: dbtypes.UUID(other)},
		{ID: dbtypes.UUID(big), ParentID: dbtypes.UUID(nested), Parts: purgeBatchLimit + 1},
	}
	parents := map[uuid.UUID]uuid.UUID{nested: folder, big: nested}
	for range 2 * purgeBatchLimit {
		id := uuid.New()
		parents[id] = nested
		rows = append(rows, &sqlcgen.ListPurgeEntriesRow{ID: dbtypes.UUID(id), ParentID: dbtypes.UUID(nested), Parts: 2})
	}
	parts := make(map[uuid.UUID]int64, len(rows))
	for _, row := range rows {
		parts[uuid.UUID(row.ID.Bytes)] = row.Parts
	}
	seen := make(map[uuid.UUID]bool, len(rows))
	for _, batch := range purgeBatches(rows) {
		var total int64
		for _, entry := range batch {
			parent, child := parents[entry.id]
			root := folder
			if entry.id == other {
				root = other
			}
			if seen[entry.id] || (child && !seen[parent]) || entry.root != root {
				t.Fatalf("entry %v repeated, before its parent or under root %v", entry.id, entry.root)
			}
			seen[entry.id] = true
			total += parts[entry.id]
		}
		if len(batch) == 0 || len(batch) > purgeBatchLimit || (total > purgeBatchLimit && len(batch) > 1) {
			t.Fatalf("batch has %d rows and %d parts", len(batch), total)
		}
	}
	if len(seen) != len(rows) {
		t.Fatalf("batches hold %d of %d rows", len(seen), len(rows))
	}
	if batches := purgeBatches(nil); len(batches) != 0 {
		t.Fatalf("empty plan has %d batches", len(batches))
	}
}

func TestIsolateRootsRunsTheOthersWithoutTheRefusedOne(t *testing.T) {
	t.Parallel()
	var batch []purgeEntry
	for range 5 {
		root := uuid.New()
		batch = append(batch, purgeEntry{id: root, root: root}, purgeEntry{id: uuid.New(), root: root})
	}
	for name, tc := range map[string]struct {
		refusal error
		done    int
	}{
		"trigger":     {&pgconn.PgError{Code: "P0001"}, 8},
		"unavailable": {&pgconn.PgError{Code: "57P01"}, 0},
		"connection":  {errors.New("connection reset"), 0},
	} {
		t.Run(name, func(t *testing.T) {
			done := make(map[uuid.UUID]bool)
			err := isolateRoots(context.Background(), batch, func(entries []purgeEntry) error {
				if slices.Contains(entries, batch[5]) {
					return tc.refusal
				}
				for _, entry := range entries {
					done[entry.id] = true
				}
				return nil
			})
			if !errors.Is(err, tc.refusal) || len(done) != tc.done || done[batch[4].id] || done[batch[5].id] {
				t.Fatalf("done = %d, want %d without the refused root: %v", len(done), tc.done, err)
			}
		})
	}
}
