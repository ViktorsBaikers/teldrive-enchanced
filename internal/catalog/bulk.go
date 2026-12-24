package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
)

const maxBulkFiles = 500

func normalizeBulkIDs(ids []uuid.UUID) ([]uuid.UUID, error) {
	if len(ids) == 0 || len(ids) > maxBulkFiles {
		return nil, ErrNotFound
	}
	seen := make(map[uuid.UUID]struct{}, len(ids))
	result := make([]uuid.UUID, 0, len(ids))
	for _, id := range ids {
		if id == uuid.Nil {
			return nil, ErrNotFound
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result, nil
}

// BulkTrash moves every requested root and all of its descendants to trash in
// one transaction. It returns every affected entry, including descendants.
func (s *Service) BulkTrash(ctx context.Context, userID int64, rawIDs []uuid.UUID) (_ []*sqlcgen.File, err error) {
	if userID <= 0 {
		return nil, ErrInvalidOwner
	}
	ids, err := normalizeBulkIDs(rawIDs)
	if err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin bulk trash: %w", err)
	}
	defer tx.Rollback(ctx)
	// Every revoked share below the roots has an event beside theirs. This transaction-local
	// lane keeps the gate wait and absolute budget but lifts only the row cap.
	// SET LOCAL ends with the transaction, so the pool never inherits it.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return nil, fmt.Errorf("select bulk event lane: %w", err)
	}
	queries := s.queries.WithTx(tx)
	fileIDs := pgUUIDs(ids)
	begun := time.Now()
	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, err
	}
	waited := time.Since(begun)
	if s.lifecycle == nil {
		return nil, ErrLifecycleUnavailable
	}

	roots, err := queries.ListActiveFilesForLifecycle(ctx, sqlcgen.ListActiveFilesForLifecycleParams{UserID: userID, FileIds: fileIDs})
	if err != nil {
		return nil, fmt.Errorf("load bulk trash roots: %w", err)
	}
	if len(roots) != len(ids) {
		return nil, ErrNotFound
	}
	subtree, err := queries.ListLifecycleSubtreeIDs(ctx, sqlcgen.ListLifecycleSubtreeIDsParams{UserID: userID, RootIds: fileIDs})
	if err != nil {
		return nil, err
	}
	defer func() { blameSize(&err, ErrTrashTooLarge, len(subtree), waited) }()
	subtreeIDs := make([]uuid.UUID, len(subtree))
	for i, id := range subtree {
		subtreeIDs[i] = uuid.UUID(id.Bytes)
	}
	if err = s.lifecycle.TerminalizeDestinationsTx(ctx, tx, userID, subtreeIDs); err != nil {
		return nil, err
	}
	if err = queries.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: userID, FileIds: subtree}); err != nil {
		return nil, err
	}
	items, err := queries.TrashFileSubtrees(ctx, sqlcgen.TrashFileSubtreesParams{UserID: userID, FileIds: fileIDs})
	if err != nil {
		return nil, fmt.Errorf("bulk trash files: %w", err)
	}
	if err := queries.RevokeSharesForFileSubtrees(ctx, sqlcgen.RevokeSharesForFileSubtreesParams{
		UserID: userID, FileIds: fileIDs,
	}); err != nil {
		return nil, fmt.Errorf("revoke bulk trashed shares: %w", err)
	}
	if err := s.CommitFiles(ctx, tx, userID, StableIDs(items)...); err != nil {
		return nil, fmt.Errorf("commit bulk trash: %w", err)
	}
	return items, nil
}

// RestoreResult says for one entry why it stayed in the trash: ErrConflict, ErrParentUnavailable
// or ErrNotFound. Err is nil when the entry is active.
type RestoreResult struct {
	FileID      uuid.UUID
	Err         error
	OlderCopies []*sqlcgen.File // see RestoreSubtree
}

// BulkRestore restores each entry in its own transaction, so that a refused entry does not stop the
// others and a large selection does not share one event budget. Another error ends the request.
// Of entries with one name in one folder, the one deleted last is restored.
func (s *Service) BulkRestore(ctx context.Context, userID int64, rawIDs []uuid.UUID) ([]RestoreResult, error) {
	ids, err := normalizeBulkIDs(rawIDs)
	if err != nil {
		return nil, err
	}
	results := make([]RestoreResult, len(ids))
	pending := make([]int, len(ids))
	for i, id := range ids {
		results[i].FileID, pending[i] = id, i
	}
	rows, err := s.queries.ListPurgeCandidates(ctx, sqlcgen.ListPurgeCandidatesParams{UserID: userID, FileIds: pgUUIDs(ids)})
	if err != nil {
		return nil, fmt.Errorf("load deletion times: %w", err)
	}
	deletedAt := make(map[uuid.UUID]time.Time, len(rows))
	for _, row := range rows {
		deletedAt[row.ID.Bytes] = row.DeletedAt.Time
	}
	slices.SortStableFunc(pending, func(a, b int) int { return deletedAt[ids[b]].Compare(deletedAt[ids[a]]) })
	for len(pending) > 0 {
		var waiting []int // their folder may be restored after them
		for _, i := range pending {
			_, olderCopies, err := s.RestoreSubtree(ctx, userID, ids[i])
			if errors.Is(err, ErrNotFound) {
				// Restored before, with its folder or by a request whose answer was lost.
				file, getErr := s.getFile(ctx, userID, ids[i])
				if getErr != nil && !errors.Is(getErr, ErrNotFound) {
					return nil, getErr
				}
				if file != nil && file.Status == sqlcgen.FileStatusActive {
					err = nil
				}
			}
			switch {
			case errors.Is(err, ErrParentUnavailable):
				waiting = append(waiting, i)
			case err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrConflict):
				return nil, err
			}
			results[i].Err, results[i].OlderCopies = err, olderCopies
		}
		if len(waiting) == len(pending) {
			break
		}
		pending = waiting
	}
	return results, nil
}

// MoveWithPolicy moves one entry using the same conflict rules as bulk move.
func (s *Service) MoveWithPolicy(ctx context.Context, userID int64, fileID uuid.UUID, parentID *uuid.UUID, expectedGeneration *int64, policy string) (*sqlcgen.File, error) {
	items, err := s.bulkMove(ctx, userID, []uuid.UUID{fileID}, parentID, expectedGeneration, policy)
	if err != nil {
		return nil, err
	}
	if len(items) != 1 {
		return nil, ErrNotFound
	}
	return items[0], nil
}

func (s *Service) BulkMove(ctx context.Context, userID int64, ids []uuid.UUID, parentID *uuid.UUID, policy string) ([]*sqlcgen.File, error) {
	return s.bulkMove(ctx, userID, ids, parentID, nil, policy)
}

func (s *Service) bulkMove(ctx context.Context, userID int64, rawIDs []uuid.UUID, parentID *uuid.UUID, expectedGeneration *int64, policy string) ([]*sqlcgen.File, error) {
	if userID <= 0 {
		return nil, ErrInvalidOwner
	}
	ids, err := normalizeBulkIDs(rawIDs)
	if err != nil {
		return nil, err
	}
	if policy == "" {
		policy = "fail"
	}
	if policy != "fail" && policy != "replace" && policy != "rename" && policy != "skip" {
		return nil, ErrConflict
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin bulk move: %w", err)
	}
	defer tx.Rollback(ctx)
	// Moving rows and replacing subtrees can emit more than the default event
	// row cap; keep the gate and budget but lift only the row cap.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return nil, fmt.Errorf("select bulk event lane: %w", err)
	}
	queries := s.queries.WithTx(tx)

	if err := lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, err
	}
	if err := checkActiveParent(ctx, queries, userID, parentID); err != nil {
		return nil, err
	}
	lockedRows, err := queries.ListActiveFilesForLifecycle(ctx, sqlcgen.ListActiveFilesForLifecycleParams{UserID: userID, FileIds: pgUUIDs(ids)})
	if err != nil {
		return nil, err
	}
	locked := make(map[uuid.UUID]*sqlcgen.File, len(ids))
	var parents []uuid.UUID // of the moved entries, each once
	for _, file := range lockedRows {
		id, ok := fileUUID(file)
		if !ok {
			return nil, ErrNotFound
		}
		if file.ParentID.Valid {
			if parent := uuid.UUID(file.ParentID.Bytes); !slices.Contains(parents, parent) {
				if err := checkActiveParent(ctx, queries, userID, &parent); err != nil {
					return nil, err
				}
				parents = append(parents, parent)
			}
		}
		locked[id] = file
	}
	if len(locked) != len(ids) {
		return nil, ErrNotFound
	}

	requested := make(map[uuid.UUID]struct{}, len(ids))
	for _, id := range ids {
		requested[id] = struct{}{}
		if parentID != nil && id == *parentID {
			return nil, ErrCycle
		}
	}
	if parentID != nil {
		ancestorIDs, err := queries.ListFileAncestorIDs(ctx, sqlcgen.ListFileAncestorIDsParams{
			FileID: dbtypes.UUID(*parentID), UserID: userID,
		})
		if err != nil {
			return nil, fmt.Errorf("list bulk move destination ancestors: %w", err)
		}
		for _, ancestorID := range ancestorIDs {
			id, ok := dbtypes.GoogleUUID(ancestorID)
			if ok && locked[id] != nil && locked[id].Kind == sqlcgen.FileKindFolder {
				return nil, ErrCycle
			}
		}
	}

	if policy == "replace" || policy == "skip" {
		// Moving both an ancestor and its descendant is ambiguous during a merge.
		// Reject the whole request rather than potentially processing either twice.
		for _, id := range parents {
			ancestors, err := queries.ListFileAncestorIDs(ctx, sqlcgen.ListFileAncestorIDsParams{
				FileID: dbtypes.UUID(id), UserID: userID,
			})
			if err != nil {
				return nil, err
			}
			for _, ancestor := range ancestors {
				ancestorID, ok := dbtypes.GoogleUUID(ancestor)
				if _, selected := requested[ancestorID]; ok && selected {
					return nil, ErrConflict
				}
			}
		}
		var invalidated []uuid.UUID
		// Retiring merge entries must terminalize uploads, imports and copies that target their subtrees.
		retire := func(ids []uuid.UUID) error {
			if s.lifecycle == nil {
				return ErrLifecycleUnavailable
			}
			subtree, err := queries.ListLifecycleSubtreeIDs(ctx, sqlcgen.ListLifecycleSubtreeIDsParams{UserID: userID, RootIds: pgUUIDs(ids)})
			if err != nil {
				return err
			}
			subtreeIDs := make([]uuid.UUID, len(subtree))
			for i, row := range subtree {
				subtreeIDs[i] = uuid.UUID(row.Bytes)
			}
			if err := s.lifecycle.TerminalizeDestinationsTx(ctx, tx, userID, subtreeIDs); err != nil {
				return err
			}
			if err := queries.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: userID, FileIds: subtree}); err != nil {
				return err
			}
			return trashMergeEntries(ctx, queries, userID, ids)
		}
		destinations := make(map[uuid.UUID]map[string]uuid.UUID)
		sources := make([]*sqlcgen.File, len(ids))
		for i, id := range ids {
			sources[i] = locked[id]
			if expectedGeneration != nil && sources[i].Generation != *expectedGeneration {
				return nil, ErrPrecondition
			}
		}
		result, err := moveAndMerge(ctx, queries, userID, sources, parentID, policy, requested, destinations, &invalidated, retire, 0)
		if err != nil {
			return nil, err
		}
		if err := s.CommitFiles(ctx, tx, userID, invalidated...); err != nil {
			return nil, classifyWriteError("commit merged move", err)
		}
		return result, nil
	}

	destination, err := queries.LockActiveDestinationEntries(ctx, sqlcgen.LockActiveDestinationEntriesParams{
		UserID: userID, ParentID: dbtypes.OptionalUUID(parentID),
	})
	if err != nil {
		return nil, fmt.Errorf("lock bulk move destination entries: %w", err)
	}
	usedNames := make(map[string]struct{}, len(destination)+len(ids))
	conflicts := make(map[string]uuid.UUID, len(destination))
	for _, entry := range destination {
		entryID, ok := dbtypes.GoogleUUID(entry.ID)
		if !ok {
			return nil, ErrConflict
		}
		usedNames[entry.Name] = struct{}{}
		conflicts[entry.Name] = entryID
	}

	names := make([]string, len(ids))
	for index, id := range ids {
		file := locked[id]
		name := file.Name
		if occupant, occupied := conflicts[name]; occupied && occupant == id {
			delete(usedNames, name)
			delete(conflicts, name)
		}
		_, nameUsed := usedNames[name]
		if nameUsed {
			switch policy {
			case "fail":
				return nil, ErrConflict
			case "rename":
				var renameErr error
				name, renameErr = nextAvailableNameFromSet(file.Name, usedNames)
				if renameErr != nil {
					return nil, renameErr
				}
			}
		}
		usedNames[name] = struct{}{}
		conflicts[name] = id
		names[index] = name
	}

	invalidated := make([]uuid.UUID, 0)
	catalogIDs := append(pgUUIDs(ids), pgUUIDs(invalidated)...)
	if parentID != nil {
		catalogIDs = append(catalogIDs, dbtypes.UUID(*parentID))
	}
	if err = queries.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: userID, FileIds: catalogIDs}); err != nil {
		return nil, err
	}
	if err = queries.AcquireAdvisoryTransactionLock(ctx, catalogDestinationLockID(userID, parentID)); err != nil {
		return nil, err
	}

	updatedRows, err := queries.MoveFilesWithNames(ctx, sqlcgen.MoveFilesWithNamesParams{
		ParentID: dbtypes.OptionalUUID(parentID), UserID: userID,
		ExpectedGeneration: dbtypes.OptionalInt8(expectedGeneration), FileIds: pgUUIDs(ids),
		Names: names,
	})
	if err != nil {
		return nil, classifyWriteError("move files", err)
	}
	if len(updatedRows) != len(ids) {
		if expectedGeneration != nil {
			return nil, ErrPrecondition
		}
		return nil, ErrNotFound
	}
	updatedByID := make(map[uuid.UUID]*sqlcgen.File, len(updatedRows))
	for _, file := range updatedRows {
		if id, ok := fileUUID(file); ok {
			updatedByID[id] = file
		}
	}
	result := make([]*sqlcgen.File, 0, len(ids))
	for _, id := range ids {
		file := updatedByID[id]
		if file == nil {
			return nil, ErrNotFound
		}
		result = append(result, file)
	}
	for _, file := range result {
		if id, ok := fileUUID(file); ok {
			invalidated = append(invalidated, id)
		}
	}
	if err := s.CommitFiles(ctx, tx, userID, invalidated...); err != nil {
		return nil, classifyWriteError("commit bulk move", err)
	}
	return result, nil
}

func nextAvailableNameFromSet(original string, used map[string]struct{}) (string, error) {
	base, extension := splitCatalogName(original)
	for sequence := 1; sequence <= 10000; sequence++ {
		candidate := base + fmt.Sprintf(" (%d)", sequence) + extension
		if _, exists := used[candidate]; !exists {
			return candidate, nil
		}
	}
	return "", ErrConflict
}

func splitCatalogName(name string) (string, string) {
	index := strings.LastIndex(name, ".")
	if index <= 0 || index == len(name)-1 {
		return name, ""
	}
	return name[:index], name[index:]
}

func catalogDestinationLockID(userID int64, parentID *uuid.UUID) int64 {
	input := []byte("teldrive/catalog-destination/")
	var user [8]byte
	binary.BigEndian.PutUint64(user[:], uint64(userID))
	input = append(input, user[:]...)
	if parentID != nil {
		input = append(input, parentID[:]...)
	} else {
		input = append(input, make([]byte, 16)...)
	}
	digest := sha256.Sum256(input)
	return int64(binary.BigEndian.Uint64(digest[:8]))
}

func pgUUIDs(ids []uuid.UUID) []pgtype.UUID {
	result := make([]pgtype.UUID, len(ids))
	for index, id := range ids {
		result[index] = dbtypes.UUID(id)
	}
	return result
}

func fileUUID(file *sqlcgen.File) (uuid.UUID, bool) {
	if file == nil || !file.ID.Valid {
		return uuid.Nil, false
	}
	return uuid.UUID(file.ID.Bytes), true
}

// StableIDs is useful to clients and tests that need deterministic ordering of
// an affected subtree returned by BulkTrash.
func StableIDs(files []*sqlcgen.File) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(files))
	for _, file := range files {
		if id, ok := fileUUID(file); ok {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return strings.Compare(a.String(), b.String()) })
	return ids
}
