package catalog

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

// moveAndMerge runs entirely inside the caller's transaction and returns one entry for each
// source. Folder collisions retain the destination's identity; only colliding files are
// replaced, through Trash so that replacement remains recoverable.
func moveAndMerge(ctx context.Context, queries *sqlcgen.Queries, userID int64, sources []*sqlcgen.File, parentID *uuid.UUID, policy string, requested map[uuid.UUID]struct{}, destinations map[uuid.UUID]map[string]uuid.UUID, invalidated *[]uuid.UUID, retire func([]uuid.UUID) error, depth int) ([]*sqlcgen.File, error) {
	if depth > 256 {
		return nil, ErrConflict
	}
	if len(sources) == 0 {
		return nil, nil
	}
	parentKey := uuid.Nil
	if parentID != nil {
		parentKey = *parentID
	}
	names, loaded := destinations[parentKey]
	if !loaded {
		if err := queries.AcquireAdvisoryTransactionLock(ctx, catalogDestinationLockID(userID, parentID)); err != nil {
			return nil, err
		}
		entries, err := queries.LockActiveDestinationEntries(ctx, sqlcgen.LockActiveDestinationEntriesParams{
			UserID: userID, ParentID: dbtypes.OptionalUUID(parentID),
		})
		if err != nil {
			return nil, err
		}
		// Read each destination namespace once, not once per incoming file.
		names = make(map[string]uuid.UUID, len(entries))
		for _, entry := range entries {
			id, ok := dbtypes.GoogleUUID(entry.ID)
			if !ok {
				return nil, ErrNotFound
			}
			names[entry.Name] = id
		}
		destinations[parentKey] = names
	}
	var occupants []uuid.UUID
	for _, source := range sources {
		if id, exists := names[source.Name]; exists && source.ID != dbtypes.UUID(id) {
			occupants = append(occupants, id)
		}
	}
	occupied := make(map[uuid.UUID]*sqlcgen.File, len(occupants))
	if len(occupants) > 0 {
		rows, err := queries.LockActiveFiles(ctx, sqlcgen.LockActiveFilesParams{UserID: userID, FileIds: pgUUIDs(occupants)})
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			occupied[uuid.UUID(row.ID.Bytes)] = row
		}
	}
	// One statement for all replaced and one for all moved entries of this folder: some per
	// entry overran the event transaction budget.
	result := make([]*sqlcgen.File, len(sources))
	var replaced, movedIDs []uuid.UUID
	var movedNames []string
	var merges [][2]uuid.UUID
	for index, source := range sources {
		sourceID, ok := fileUUID(source)
		if !ok {
			return nil, ErrNotFound
		}
		if id, exists := names[source.Name]; exists {
			if id == sourceID {
				result[index] = source
				continue
			}
			if _, moving := requested[id]; moving {
				return nil, ErrConflict
			}
			destination := occupied[id]
			// A file/folder collision must never implicitly delete either tree.
			if destination == nil || source.Kind != destination.Kind {
				return nil, ErrConflict
			}
			if source.Kind == sqlcgen.FileKindFolder {
				merges = append(merges, [2]uuid.UUID{sourceID, id})
				result[index] = destination
				continue
			}
			if policy == "skip" {
				result[index] = source
				continue
			}
			replaced = append(replaced, id)
		}
		names[source.Name] = sourceID
		movedIDs, movedNames = append(movedIDs, sourceID), append(movedNames, source.Name)
	}
	if len(replaced) > 0 {
		if err := retire(replaced); err != nil {
			return nil, err
		}
	}
	if len(movedIDs) > 0 {
		rows, err := queries.MoveFilesWithNames(ctx, sqlcgen.MoveFilesWithNamesParams{
			UserID: userID, ParentID: dbtypes.OptionalUUID(parentID),
			FileIds: pgUUIDs(movedIDs), Names: movedNames,
		})
		if err != nil {
			return nil, classifyWriteError("move merged entries", err)
		}
		moved := make(map[uuid.UUID]*sqlcgen.File, len(rows))
		for _, row := range rows {
			moved[uuid.UUID(row.ID.Bytes)] = row
		}
		for index, source := range sources {
			if result[index] != nil {
				continue
			}
			if result[index] = moved[uuid.UUID(source.ID.Bytes)]; result[index] == nil {
				return nil, ErrNotFound
			}
		}
	}
	*invalidated = append(append(*invalidated, replaced...), movedIDs...)
	// Last: a requested entry may have to leave one of these folders first.
	for _, merge := range merges {
		if err := mergeFolder(ctx, queries, userID, merge[0], merge[1], policy, requested, destinations, invalidated, retire, depth); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func mergeFolder(ctx context.Context, queries *sqlcgen.Queries, userID int64, sourceID, destinationID uuid.UUID, policy string, requested map[uuid.UUID]struct{}, destinations map[uuid.UUID]map[string]uuid.UUID, invalidated *[]uuid.UUID, retire func([]uuid.UUID) error, depth int) error {
	ancestors, err := queries.ListFileAncestorIDs(ctx, sqlcgen.ListFileAncestorIDsParams{
		UserID: userID, FileID: dbtypes.UUID(sourceID),
	})
	if err != nil {
		return err
	}
	for _, ancestor := range ancestors {
		id, ok := dbtypes.GoogleUUID(ancestor)
		if ok && id == destinationID {
			return ErrCycle
		}
	}
	children, err := queries.LockActiveDestinationEntries(ctx, sqlcgen.LockActiveDestinationEntriesParams{
		UserID: userID, ParentID: dbtypes.UUID(sourceID),
	})
	if err != nil {
		return err
	}
	childIDs := make([]uuid.UUID, 0, len(children))
	for _, child := range children {
		id, ok := dbtypes.GoogleUUID(child.ID)
		if !ok {
			return ErrNotFound
		}
		childIDs = append(childIDs, id)
	}
	locked, err := queries.LockActiveFiles(ctx, sqlcgen.LockActiveFilesParams{
		UserID: userID, FileIds: pgUUIDs(childIDs),
	})
	if err != nil {
		return err
	}
	if len(locked) != len(childIDs) {
		return ErrConflict
	}
	if _, err := moveAndMerge(ctx, queries, userID, locked, &destinationID, policy, requested, destinations, invalidated, retire, depth+1); err != nil {
		return err
	}
	remaining, err := queries.LockActiveDestinationEntries(ctx, sqlcgen.LockActiveDestinationEntriesParams{
		UserID: userID, ParentID: dbtypes.UUID(sourceID),
	})
	if err != nil {
		return err
	}
	if len(remaining) > 0 {
		// Skipped files (and their containing folders) stay at source.
		return nil
	}
	// All active children have moved successfully. Retire only the now
	// empty source folder, preserving the destination and its shares.
	if err := retire([]uuid.UUID{sourceID}); err != nil {
		return err
	}
	*invalidated = append(*invalidated, sourceID, destinationID)
	return nil
}

func trashMergeEntries(ctx context.Context, queries *sqlcgen.Queries, userID int64, ids []uuid.UUID) error {
	if _, err := queries.TrashFileSubtrees(ctx, sqlcgen.TrashFileSubtreesParams{
		UserID: userID, FileIds: pgUUIDs(ids),
	}); err != nil {
		return fmt.Errorf("trash replaced entries: %w", err)
	}
	return queries.RevokeSharesForFileSubtrees(ctx, sqlcgen.RevokeSharesForFileSubtreesParams{
		UserID: userID, FileIds: pgUUIDs(ids),
	})
}
