package fileops

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

var (
	ErrInvalidInput         = errors.New("invalid file operation input")
	ErrNotFound             = errors.New("file not found")
	ErrNotTrashed           = errors.New("file must be trashed before permanent deletion")
	ErrLifecycleUnavailable = error(logging.Reason("file operation lifecycle is not configured"))
	ErrPurgeIncomplete      = error(logging.Reason("physical purge is incomplete"))
	ErrCopyTooLarge         = error(logging.Reason("copy is too large to be published in one transaction"))
	ErrCopyReplacesSource   = fmt.Errorf("copy would replace its source or an entry of another kind: %w", catalog.ErrConflict)
	// Stored results of a copy: its key can never succeed. The database forbids that such an
	// operation is published.
	ErrCopyFailed   = error(logging.Reason("the original copy failed"))
	ErrCopyConflict = fmt.Errorf("the original copy ended in a conflict: %w", catalog.ErrConflict)
)

type Service struct {
	pool      *pgxpool.Pool
	queries   *sqlcgen.Queries
	catalog   *catalog.Service
	channels  *channels.Service
	storage   telegramstore.Storage
	lifecycle *lifecycle.Service
	commit    func(context.Context, pgx.Tx) error
}

type CopyInput struct {
	UserID         int64
	FileID         uuid.UUID
	ParentID       *uuid.UUID
	Name           *string
	ConflictPolicy sqlcgen.NameConflictPolicy
	Admission      *lifecycle.RequestAdmissionInput
}

type treeNode struct {
	File  sqlcgen.File
	Depth int32
}

type copiedPart struct {
	Part      sqlcgen.FilePart
	Stored    telegramstore.StoredPart
	ReceiptID uuid.UUID
}

type copiedFileRecord struct {
	ID                   uuid.UUID  `json:"id"`
	UserID               int64      `json:"user_id"`
	ParentID             *uuid.UUID `json:"parent_id"`
	Name                 string     `json:"name"`
	Kind                 string     `json:"kind"`
	MIMEType             *string    `json:"mime_type"`
	Size                 *int64     `json:"size"`
	HashAlgorithm        *string    `json:"hash_algorithm"`
	HashValue            *string    `json:"hash_value"`
	Encryption           bool       `json:"encryption"`
	EncryptionKeyVersion *int32     `json:"encryption_key_version"`
	ModTime              time.Time  `json:"mod_time"`
}

type copiedFilePartRecord struct {
	FileID      uuid.UUID `json:"file_id"`
	PartNo      int32     `json:"part_no"`
	ChannelID   int64     `json:"channel_id"`
	MessageID   int64     `json:"message_id"`
	PlainSize   *int64    `json:"plain_size"`
	StoredSize  *int64    `json:"stored_size"`
	Checksum    *string   `json:"checksum"`
	Salt        *string   `json:"salt"`
	BlockHashes []byte    `json:"block_hashes"`
	ReceiptID   uuid.UUID `json:"receipt_id"`
}

func NewService(pool *pgxpool.Pool, catalogService *catalog.Service, channelService *channels.Service, storage telegramstore.Storage) (*Service, error) {
	if pool == nil || catalogService == nil || channelService == nil || storage == nil {
		return nil, ErrInvalidInput
	}
	return &Service{pool: pool, queries: sqlcgen.New(pool), catalog: catalogService, channels: channelService, storage: storage, commit: func(ctx context.Context, tx pgx.Tx) error { return tx.Commit(ctx) }}, nil
}

// BindLifecycle is initialization-only; every publisher and deleter shares one policy.
func (s *Service) BindLifecycle(policy *lifecycle.Service) error {
	if policy == nil || s.lifecycle != nil {
		return ErrLifecycleUnavailable
	}
	s.lifecycle = policy
	return nil
}

// GetRequestAdmission returns a scoped binding hint, not authorization.
func (s *Service) GetRequestAdmission(ctx context.Context, scope lifecycle.RequestScope, key uuid.UUID) (*sqlcgen.RequestAdmission, error) {
	if s.lifecycle == nil {
		return nil, ErrLifecycleUnavailable
	}
	return s.lifecycle.GetRequestAdmission(ctx, scope, "copy", key)
}

// GetCopyOperation returns an owner-scoped copy operation hint, not authorization.
func (s *Service) GetCopyOperation(ctx context.Context, userID int64, operationID uuid.UUID) (*sqlcgen.RemoteWriteReceipt, error) {
	if userID <= 0 || operationID == uuid.Nil {
		return nil, ErrInvalidInput
	}
	if s.lifecycle == nil {
		return nil, ErrLifecycleUnavailable
	}
	operation, err := s.queries.GetRemoteWriteReceipt(ctx, dbtypes.UUID(operationID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get copy operation: %w", err)
	}
	if operation.UserID != userID || operation.RowKind != "copy_operation" {
		return nil, ErrNotFound
	}
	if operation.PublishedAt.Valid {
		if _, err := s.activeCopyResult(ctx, userID, operation.ResultFileID); err != nil {
			return nil, err
		}
	}
	return operation, nil
}

const (
	copyLeaseTTL = time.Minute
	// A copy without a result has failed this long after the end of its lease. Longer than the
	// publishing transaction may take (5 s), with a reserve for a database clock that is set back.
	copyEndMargin     = 30 * time.Second
	observeRetryDelay = 3 * time.Second
	// copyPublishLimit bounds the entries, the file parts, the replaced entries and the parts
	// of unfinished uploads in them that one copy publishes. They share a transaction, which
	// has five seconds because of its events.
	// Measured beside 540,000 other parts, 8,000 took 1.1 to 2.7 seconds and 15,000 up to 4.9.
	copyPublishLimit = 8000
)

func (s *Service) Copy(ctx context.Context, in CopyInput) (*sqlcgen.File, error) {
	if in.UserID <= 0 || in.FileID == uuid.Nil {
		return nil, ErrInvalidInput
	}
	if s.lifecycle == nil {
		return nil, ErrLifecycleUnavailable
	}
	if in.Admission != nil {
		binding, err := s.lifecycle.GetRequestAdmission(ctx, in.Admission.Scope, "copy", in.Admission.RequestKey)
		if err == nil {
			if binding.UserID != in.UserID || !bytes.Equal(binding.RequestFingerprint, in.Admission.RequestFingerprint[:]) {
				return nil, lifecycle.ErrRequestMismatch
			}
			return s.copyOutcome(ctx, in.UserID, binding.CopyOperationID)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return nil, err
		}
	}
	if in.ConflictPolicy == "" {
		in.ConflictPolicy = sqlcgen.NameConflictPolicyFail
	}
	switch in.ConflictPolicy {
	case sqlcgen.NameConflictPolicyFail, sqlcgen.NameConflictPolicyRename, sqlcgen.NameConflictPolicyReplace:
	default:
		return nil, ErrInvalidInput
	}
	operationID, rootNewID, token := uuid.New(), uuid.New(), uuid.New()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = lifecycle.LockOwnerTx(ctx, tx, in.UserID); err != nil {
		return nil, err
	}
	q := s.queries.WithTx(tx)
	operation, created, err := s.lifecycle.ReserveCopyTx(ctx, tx, lifecycle.ReserveCopyInput{
		UserID: in.UserID, Admission: in.Admission, OperationID: operationID, RootResultFileID: rootNewID,
		LeaseToken: token, DestinationParentID: in.ParentID, DestinationIsRoot: in.ParentID == nil,
		LeaseExpiresAt: time.Now().UTC().Add(copyLeaseTTL),
	})
	if err != nil {
		return nil, err
	}
	if !created {
		if err = tx.Rollback(ctx); err != nil {
			return nil, err
		}
		return s.copyOutcome(ctx, in.UserID, operation.ID)
	}
	source, err := q.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{UserID: in.UserID, FileID: dbtypes.UUID(in.FileID)})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if source.Status != sqlcgen.FileStatusActive {
		return nil, ErrNotFound
	}
	// A lost reservation ACK never authorizes a send, even if reservation committed.
	if err = tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit copy reservation: %w", err)
	}
	var budget context.Context
	var cancel context.CancelFunc
	defer func() {
		if cancel != nil {
			cancel()
		}
	}()
	cleanupContext := func() context.Context {
		if budget == nil {
			budget, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		}
		return budget
	}
	fail := func(primary error) (*sqlcgen.File, error) {
		if op, readErr := s.queries.GetRemoteWriteReceipt(cleanupContext(), dbtypes.UUID(operationID)); readErr == nil && op.TerminalFailureCode.String == "copy_destination_unavailable" {
			primary = errors.Join(lifecycle.ErrCopyDestinationUnavailable, primary)
		}
		code := "copy_failed"
		switch {
		case errors.Is(primary, lifecycle.ErrCopyDestinationUnavailable):
			code = "copy_destination_unavailable"
		case errors.Is(primary, catalog.ErrConflict):
			code = "copy_conflict"
		case errors.Is(primary, ErrNotFound), errors.Is(primary, catalog.ErrNotFound):
			code = "copy_source_unavailable"
		case errors.Is(primary, ErrCopyTooLarge):
			code = "copy_too_large"
		}
		return nil, errors.Join(primary, s.abandonCopy(cleanupContext(), in.UserID, operationID, code))
	}
	nodes, err := s.loadTree(ctx, in.UserID, in.FileID)
	if err != nil {
		return fail(err)
	}
	idMap := make(map[uuid.UUID]uuid.UUID, len(nodes))
	for _, node := range nodes {
		oldID, ok := dbtypes.GoogleUUID(node.File.ID)
		if !ok || node.File.Status != sqlcgen.FileStatusActive {
			return fail(ErrNotFound)
		}
		if oldID == in.FileID {
			idMap[oldID] = rootNewID
		} else {
			idMap[oldID] = uuid.New()
		}
	}
	rootName := nodes[0].File.Name
	if in.Name != nil {
		rootName = *in.Name
	}
	sourceIDs := make([]uuid.UUID, 0, len(nodes))
	for _, node := range nodes {
		if node.File.Kind == sqlcgen.FileKindFile {
			sourceIDs = append(sourceIDs, uuid.UUID(node.File.ID.Bytes))
		}
	}
	parts, err := s.queries.ListFilePartsByFileIDs(ctx, pgUUIDs(sourceIDs))
	if err != nil {
		return fail(fmt.Errorf("list copied file parts: %w", err))
	}
	_, replacing, err := copyConflict(ctx, s.queries, in, rootName, nodes)
	if err != nil {
		return fail(err)
	}
	uploading, err := s.queries.CountUnfinishedUploadReceipts(ctx, sqlcgen.CountUnfinishedUploadReceiptsParams{UserID: in.UserID, ParentIds: pgUUIDs(replacing)})
	if err != nil {
		return fail(fmt.Errorf("count replaced upload parts: %w", err))
	}
	if len(nodes)+len(parts)+len(replacing)+int(uploading) > copyPublishLimit {
		return fail(ErrCopyTooLarge)
	}
	destinationChannels, err := s.channels.ResolveMany(ctx, in.UserID, len(parts))
	if err != nil {
		return fail(err)
	}
	copied := make(map[uuid.UUID][]copiedPart, len(sourceIDs))
	for index, part := range parts {
		if err = s.renewCopy(ctx, in.UserID, operationID, token); err != nil {
			return fail(err)
		}
		oldID, ok := dbtypes.GoogleUUID(part.FileID)
		if !ok {
			return fail(ErrNotFound)
		}
		resultID := idMap[oldID]
		receiptID := uuid.New()
		_, err = s.lifecycle.Reserve(ctx, lifecycle.ReserveInput{
			ID: receiptID, UserID: in.UserID, ChannelID: destinationChannels[index], OriginKind: "copy",
			PartNo: part.PartNo, LeaseToken: token, OperationID: &operationID, ResultFileID: &resultID,
			LeaseExpiresAt: time.Now().UTC().Add(copyLeaseTTL),
		})
		if err != nil {
			return fail(err)
		}
		stopRenewal := keepRenewed(ctx, copyLeaseTTL/3, func(ctx context.Context) error {
			return s.renewCopy(ctx, in.UserID, operationID, token)
		})
		stored, remoteErr := s.storage.CopyPart(ctx, in.UserID, part.ChannelID, part.MessageID, destinationChannels[index])
		stopRenewal()
		// Only a validated destination identity may enter the ledger, including receipt-plus-error.
		trusted := stored.ChannelID == destinationChannels[index] && stored.MessageID > 0 &&
			(stored.ChannelID != part.ChannelID || stored.MessageID != part.MessageID)
		if trusted {
			observation := lifecycle.ObserveInput{
				ReceiptID: receiptID, UserID: in.UserID, ChannelID: stored.ChannelID, MessageID: stored.MessageID,
				LeaseToken: token, PartNo: part.PartNo, OperationID: &operationID, ResultFileID: &resultID,
			}
			observed, observeErr := s.lifecycle.Observe(cleanupContext(), observation)
			if observeErr != nil && !errors.Is(observeErr, lifecycle.ErrReceiptConflict) {
				// Without this record nothing ever finds the message again.
				time.Sleep(observeRetryDelay)
				cancel()
				cancel, budget = nil, nil
				observed, observeErr = s.lifecycle.Observe(cleanupContext(), observation)
			}
			if observeErr != nil {
				return fail(errors.Join(remoteErr, observeErr))
			}
			if observed.State != "observed" {
				return fail(errors.Join(lifecycle.ErrCopyDestinationUnavailable, remoteErr))
			}
		}
		if remoteErr != nil {
			primary := fmt.Errorf("copy Telegram part %d: %w", part.PartNo, remoteErr)
			if fenceErr := s.renewCopy(cleanupContext(), in.UserID, operationID, token); errors.Is(fenceErr, lifecycle.ErrCopyDestinationUnavailable) {
				primary = errors.Join(fenceErr, primary)
			}
			return fail(primary)
		}
		if !trusted {
			return fail(lifecycle.ErrReceiptConflict)
		}
		if !part.StoredSize.Valid || stored.Size != part.StoredSize.Int64 {
			return fail(telegramstore.ErrSizeMismatch)
		}
		copied[oldID] = append(copied[oldID], copiedPart{Part: *part, Stored: stored, ReceiptID: receiptID})
		// A successful observed step has no cleanup debt. A failing step retains its
		// same budget through abandonment, enqueue and every grouped delete.
		cancel()
		cancel = nil
		budget = nil
	}
	result, replaced, publishErr, uncertain := s.publishCopy(ctx, in, operationID, token, rootNewID, rootName, nodes, idMap, copied)
	if publishErr != nil {
		if uncertain {
			winner, outcomeErr := s.copyOutcome(cleanupContext(), in.UserID, dbtypes.UUID(operationID))
			if outcomeErr == nil {
				s.catalog.InvalidateFiles(cleanupContext(), in.UserID, replaced...)
				return winner, nil
			}
			// Unavailable or merely unfinished readback is not proof of rollback.
			return nil, errors.Join(publishErr, outcomeErr)
		}
		return fail(publishErr)
	}
	s.catalog.InvalidateFiles(ctx, in.UserID, replaced...)
	return result, nil
}

func (s *Service) copyOutcome(ctx context.Context, userID int64, operationID pgtype.UUID) (*sqlcgen.File, error) {
	op, err := s.queries.GetRemoteWriteReceipt(ctx, operationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read original copy outcome: %w", err)
	}
	if op.UserID != userID || op.RowKind != "copy_operation" {
		return nil, lifecycle.ErrRequestMismatch
	}
	abandoned := false
	if !op.TerminalAt.Valid && !op.PublishedAt.Valid {
		now, err := s.queries.LifecycleDatabaseTime(ctx)
		if err != nil {
			return nil, fmt.Errorf("read database time: %w", err)
		}
		ended := func() bool { return now.Time.After(op.LeaseExpiresAt.Time.Add(copyEndMargin)) }
		if ended() {
			// Publishing needs a live lease and holds this row until its commit is visible. So the
			// locked read waits for a late commit, and without one there can be none any more.
			if op, err = s.queries.LockCopyOperation(ctx, sqlcgen.LockCopyOperationParams{UserID: userID, OperationID: operationID}); err != nil {
				return nil, fmt.Errorf("lock original copy operation: %w", err)
			}
			abandoned = ended()
		}
	}
	if op.TerminalAt.Valid {
		switch op.TerminalFailureCode.String {
		case "copy_destination_unavailable":
			return nil, lifecycle.ErrCopyDestinationUnavailable
		case "copy_conflict":
			return nil, ErrCopyConflict
		case "copy_source_unavailable":
			return nil, ErrNotFound
		case "copy_too_large":
			return nil, ErrCopyTooLarge
		default:
			return nil, fmt.Errorf("%w: %s", ErrCopyFailed, op.TerminalFailureCode.String)
		}
	}
	if !op.PublishedAt.Valid {
		if abandoned {
			return nil, fmt.Errorf("%w: its lease has ended", ErrCopyFailed)
		}
		return nil, catalog.ErrConflict
	}
	return s.activeCopyResult(ctx, userID, op.ResultFileID)
}

func (s *Service) activeCopyResult(ctx context.Context, userID int64, resultID pgtype.UUID) (*sqlcgen.File, error) {
	file, err := s.queries.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{UserID: userID, FileID: resultID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if file.Status != sqlcgen.FileStatusActive {
		return nil, ErrNotFound
	}
	if file.ParentID.Valid {
		active, err := s.queries.IsLifecycleDestinationActive(ctx, sqlcgen.IsLifecycleDestinationActiveParams{UserID: userID, ParentID: file.ParentID})
		if err != nil {
			return nil, err
		}
		if !active {
			return nil, ErrNotFound
		}
	}
	return file, nil
}

// keepRenewed renews the lease while one part is copied: a flood wait can take longer than
// the lease. The next step of the copy finds a lease that is lost. stop waits for the renewal.
func keepRenewed(ctx context.Context, every time.Duration, renew func(context.Context) error) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if errors.Is(renew(ctx), lifecycle.ErrCopyDestinationUnavailable) {
					return
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (s *Service) renewCopy(ctx context.Context, owner int64, operationID, token uuid.UUID) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = lifecycle.LockOwnerTx(ctx, tx, owner); err != nil {
		return err
	}
	q := s.queries.WithTx(tx)
	op, err := q.LockCopyOperation(ctx, sqlcgen.LockCopyOperationParams{UserID: owner, OperationID: dbtypes.UUID(operationID)})
	if err != nil {
		return err
	}
	if op.TerminalAt.Valid || op.PublishedAt.Valid || op.LeaseToken != dbtypes.UUID(token) || !op.LeaseExpiresAt.Time.After(time.Now()) {
		return lifecycle.ErrCopyDestinationUnavailable
	}
	expires := time.Now().UTC().Add(copyLeaseTTL)
	if !expires.After(op.LeaseExpiresAt.Time) {
		return tx.Commit(ctx)
	}
	if _, err = q.RenewCopyOperation(ctx, sqlcgen.RenewCopyOperationParams{UserID: owner, OperationID: op.ID, LeaseToken: dbtypes.UUID(token), LeaseExpiresAt: dbtypes.Time(expires)}); errors.Is(err, pgx.ErrNoRows) {
		return lifecycle.ErrCopyDestinationUnavailable
	} else if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) abandonCopy(ctx context.Context, owner int64, operationID uuid.UUID, code string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = lifecycle.LockOwnerTx(ctx, tx, owner); err != nil {
		return err
	}
	q := s.queries.WithTx(tx)
	rows, err := q.ListCopyOperationReceipts(ctx, sqlcgen.ListCopyOperationReceiptsParams{UserID: owner, OperationIds: pgUUIDs([]uuid.UUID{operationID})})
	if err != nil {
		return err
	}
	op, err := q.LockCopyOperation(ctx, sqlcgen.LockCopyOperationParams{UserID: owner, OperationID: dbtypes.UUID(operationID)})
	if err != nil {
		return err
	}
	if op.PublishedAt.Valid {
		return nil
	}
	if _, err = q.TerminalizeCopyOperation(ctx, sqlcgen.TerminalizeCopyOperationParams{UserID: owner, OperationID: op.ID, FailureCode: code}); err != nil {
		return err
	}
	ids := make([]uuid.UUID, len(rows))
	for i, r := range rows {
		ids[i] = uuid.UUID(r.ID.Bytes)
	}
	if len(ids) == 0 {
		return tx.Commit(ctx)
	}
	if err = s.lifecycle.StageCleanupTx(ctx, tx, lifecycle.StageCleanupInput{UserID: owner, ReceiptIDs: ids, PrimaryCode: code}); err != nil {
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	return s.lifecycle.RecoverWithinBudget(ctx, owner, ids)
}

// copyConflict returns the active destination entry that has the name of the copy and, when
// the policy replaces it, its whole subtree. What is replaced does not go to the trash, so it
// is never the source, a part of it, a folder that holds it or an entry of another kind.
func copyConflict(ctx context.Context, q *sqlcgen.Queries, in CopyInput, rootName string, nodes []treeNode) (*uuid.UUID, []uuid.UUID, error) {
	entries, err := q.ListActiveDestinationEntries(ctx, sqlcgen.ListActiveDestinationEntriesParams{UserID: in.UserID, ParentID: dbtypes.OptionalUUID(in.ParentID)})
	if err != nil {
		return nil, nil, err
	}
	index := slices.IndexFunc(entries, func(entry *sqlcgen.ListActiveDestinationEntriesRow) bool { return entry.Name == rootName })
	if index < 0 {
		return nil, nil, nil
	}
	conflictID := uuid.UUID(entries[index].ID.Bytes)
	if in.ConflictPolicy != sqlcgen.NameConflictPolicyReplace {
		return &conflictID, nil, nil
	}
	inSource := func(node treeNode) bool { return node.File.ID == entries[index].ID }
	if entries[index].Kind != nodes[0].File.Kind || slices.ContainsFunc(nodes, inSource) {
		return nil, nil, ErrCopyReplacesSource
	}
	ids, err := q.ListLifecycleSubtreeIDs(ctx, sqlcgen.ListLifecycleSubtreeIDsParams{UserID: in.UserID, RootIds: pgUUIDs([]uuid.UUID{conflictID})})
	if err != nil {
		return nil, nil, err
	}
	replaced := make([]uuid.UUID, len(ids))
	for i, id := range ids {
		replaced[i] = uuid.UUID(id.Bytes)
	}
	if slices.Contains(replaced, in.FileID) {
		return nil, nil, ErrCopyReplacesSource
	}
	return &conflictID, replaced, nil
}

func (s *Service) publishCopy(ctx context.Context, in CopyInput, operationID, token, rootID uuid.UUID, rootName string, nodes []treeNode, idMap map[uuid.UUID]uuid.UUID, copied map[uuid.UUID][]copiedPart) (*sqlcgen.File, []uuid.UUID, error, bool) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err, false
	}
	defer tx.Rollback(ctx)
	// Copying a folder inserts one event-emitting row per copied entry in this
	// transaction. The lane keeps the gate wait and absolute budget but lifts only
	// the row cap. SET LOCAL ends with the transaction, so the pool never inherits it.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return nil, nil, fmt.Errorf("select bulk event lane: %w", err), false
	}
	if err = lifecycle.LockOwnerTx(ctx, tx, in.UserID); err != nil {
		return nil, nil, err, false
	}
	q := s.queries.WithTx(tx)
	conflictID, replaced, err := copyConflict(ctx, q, in, rootName, nodes)
	if err != nil {
		return nil, nil, err, false
	}
	// Include this result and destination so all origins precede any physical/catalog locks.
	affected := append(slices.Clone(replaced), rootID)
	if in.ParentID != nil {
		affected = append(affected, *in.ParentID)
	}
	if err = lifecycle.LockHierarchyTx(ctx, tx, in.UserID, affected, nil); err != nil {
		return nil, nil, err, false
	}
	op, err := q.LockCopyOperation(ctx, sqlcgen.LockCopyOperationParams{UserID: in.UserID, OperationID: dbtypes.UUID(operationID)})
	if err != nil {
		return nil, nil, err, false
	}
	if op.TerminalAt.Valid || op.PublishedAt.Valid || op.LeaseToken != dbtypes.UUID(token) || !op.LeaseExpiresAt.Time.After(time.Now()) {
		return nil, nil, lifecycle.ErrCopyDestinationUnavailable, false
	}
	if in.ParentID != nil {
		active, err := q.IsLifecycleDestinationActive(ctx, sqlcgen.IsLifecycleDestinationActiveParams{UserID: in.UserID, ParentID: dbtypes.UUID(*in.ParentID)})
		if err != nil {
			return nil, nil, err, false
		}
		if !active {
			return nil, nil, lifecycle.ErrCopyDestinationUnavailable, false
		}
	}
	originalIDs := make([]uuid.UUID, len(nodes))
	for i, n := range nodes {
		originalIDs[i] = uuid.UUID(n.File.ID.Bytes)
	}
	current, err := q.ListActiveFilesForLifecycle(ctx, sqlcgen.ListActiveFilesForLifecycleParams{UserID: in.UserID, FileIds: pgUUIDs(originalIDs)})
	if err != nil {
		return nil, nil, err, false
	}
	if len(current) != len(nodes) {
		return nil, nil, ErrNotFound, false
	}
	for _, node := range nodes {
		index, found := slices.BinarySearchFunc(current, node.File.ID, func(file *sqlcgen.File, id pgtype.UUID) int { return bytes.Compare(file.ID.Bytes[:], id.Bytes[:]) })
		if !found || current[index].Generation != node.File.Generation || current[index].ParentID != node.File.ParentID {
			return nil, nil, catalog.ErrConflict, false
		}
	}
	if len(replaced) > 0 {
		if err = s.lifecycle.TerminalizeLockedDestinationsTx(ctx, tx, in.UserID, replaced); err != nil {
			return nil, nil, err, false
		}
	}
	receiptIDs := make([]uuid.UUID, 0)
	for _, parts := range copied {
		for _, part := range parts {
			receiptIDs = append(receiptIDs, part.ReceiptID)
		}
	}
	// Each copy receipt already carries its immutable per-file result identity.
	if len(receiptIDs) > 0 {
		if err = s.lifecycle.BindTx(ctx, tx, lifecycle.BindInput{UserID: in.UserID, ReceiptIDs: receiptIDs}); err != nil {
			return nil, nil, err, false
		}
	}
	catalogIDs := append(slices.Clone(originalIDs), affected...)
	if err = q.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: in.UserID, FileIds: pgUUIDs(catalogIDs)}); err != nil {
		return nil, nil, err, false
	}
	if err = q.AcquireAdvisoryTransactionLock(ctx, copyDestinationLockID(in.UserID, in.ParentID)); err != nil {
		return nil, nil, err, false
	}
	if conflictID != nil {
		switch in.ConflictPolicy {
		case sqlcgen.NameConflictPolicyFail:
			return nil, nil, catalog.ErrConflict, false
		case sqlcgen.NameConflictPolicyRename:
			rootName, err = nextAvailableCopyName(ctx, q, in.UserID, in.ParentID, rootName)
			if err != nil {
				return nil, nil, err, false
			}
		case sqlcgen.NameConflictPolicyReplace:
			if err = q.MarkFileSubtreeDeletionPending(ctx, sqlcgen.MarkFileSubtreeDeletionPendingParams{UserID: in.UserID, FileID: dbtypes.UUID(*conflictID)}); err != nil {
				return nil, nil, err, false
			}
			if err = q.RevokeSharesForFileSubtree(ctx, sqlcgen.RevokeSharesForFileSubtreeParams{UserID: in.UserID, FileID: dbtypes.UUID(*conflictID)}); err != nil {
				return nil, nil, err, false
			}
		}
	}
	files := make([]copiedFileRecord, 0, len(nodes))
	parts := make([]copiedFilePartRecord, 0)
	for _, node := range nodes {
		oldID := uuid.UUID(node.File.ID.Bytes)
		newID := idMap[oldID]
		var parent *uuid.UUID
		name := node.File.Name
		if oldID == in.FileID {
			parent = in.ParentID
			name = rootName
		} else if node.File.ParentID.Valid {
			mapped := idMap[uuid.UUID(node.File.ParentID.Bytes)]
			parent = &mapped
		}
		files = append(files, copiedFileRecord{ID: newID, UserID: in.UserID, ParentID: parent, Name: name, Kind: string(node.File.Kind), MIMEType: optionalText(node.File.MimeType), Size: optionalInt64(node.File.Size), HashAlgorithm: optionalText(node.File.HashAlgorithm), HashValue: optionalText(node.File.HashValue), Encryption: node.File.Encryption, EncryptionKeyVersion: optionalInt32(node.File.EncryptionKeyVersion), ModTime: node.File.ModTime.Time})
		for _, part := range copied[oldID] {
			parts = append(parts, copiedFilePartRecord{FileID: newID, PartNo: part.Part.PartNo, ChannelID: part.Stored.ChannelID, MessageID: part.Stored.MessageID, PlainSize: optionalInt64(part.Part.PlainSize), StoredSize: optionalInt64(part.Part.StoredSize), Checksum: optionalText(part.Part.Checksum), Salt: optionalText(part.Part.Salt), BlockHashes: part.Part.BlockHashes, ReceiptID: part.ReceiptID})
		}
	}
	encoded, err := json.Marshal(files)
	if err != nil {
		return nil, nil, err, false
	}
	inserted, err := q.InsertCopiedFiles(ctx, encoded)
	if err != nil {
		return nil, nil, err, false
	}
	if len(inserted) != len(files) {
		return nil, nil, ErrNotFound, false
	}
	if len(parts) > 0 {
		encoded, err = json.Marshal(parts)
		if err != nil {
			return nil, nil, err, false
		}
		count, err := q.InsertCopiedFileParts(ctx, encoded)
		if err != nil {
			return nil, nil, err, false
		}
		if count != int64(len(parts)) {
			return nil, nil, lifecycle.ErrDeletionFenced, false
		}
	}
	count, err := q.PublishCopyOperation(ctx, sqlcgen.PublishCopyOperationParams{UserID: in.UserID, OperationID: op.ID, LeaseToken: dbtypes.UUID(token)})
	if err != nil {
		return nil, nil, err, false
	}
	if count != 1 {
		return nil, nil, lifecycle.ErrCopyDestinationUnavailable, false
	}
	if err = s.commit(ctx, tx); err != nil {
		return nil, replaced, fmt.Errorf("commit file copy: %w", err), !errors.Is(err, pgx.ErrTxCommitRollback)
	}
	for _, file := range inserted {
		if file.ID == dbtypes.UUID(rootID) {
			return file, replaced, nil, false
		}
	}
	return nil, nil, ErrNotFound, true
}

func optionalText(value pgtype.Text) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

func optionalInt64(value pgtype.Int8) *int64 {
	if !value.Valid {
		return nil
	}
	return &value.Int64
}

func optionalInt32(value pgtype.Int4) *int32 {
	if !value.Valid {
		return nil
	}
	return &value.Int32
}

func nextAvailableCopyName(ctx context.Context, queries *sqlcgen.Queries, userID int64, parentID *uuid.UUID, original string) (string, error) {
	names, err := queries.ListActiveNames(ctx, sqlcgen.ListActiveNamesParams{
		UserID: userID, ParentID: dbtypes.OptionalUUID(parentID),
	})
	if err != nil {
		return "", fmt.Errorf("list copy destination names: %w", err)
	}
	used := make(map[string]struct{}, len(names))
	for _, name := range names {
		used[name] = struct{}{}
	}
	base, extension := splitCopyName(original)
	for sequence := 1; sequence <= 10000; sequence++ {
		candidate := base + fmt.Sprintf(" (%d)", sequence) + extension
		if _, exists := used[candidate]; !exists {
			return candidate, nil
		}
	}
	return "", catalog.ErrConflict
}

func splitCopyName(name string) (string, string) {
	index := strings.LastIndex(name, ".")
	if index <= 0 || index == len(name)-1 {
		return name, ""
	}
	return name[:index], name[index:]
}

func copyDestinationLockID(userID int64, parentID *uuid.UUID) int64 {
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
func (s *Service) CleanTrash(ctx context.Context, userID int64) (int64, error) {
	if userID <= 0 {
		return 0, ErrInvalidInput
	}
	if s.lifecycle == nil {
		return 0, ErrLifecycleUnavailable
	}
	if err := lifecycle.RequireWorkersReleased(ctx, s.pool); err != nil {
		return 0, err
	}
	rows, err := s.queries.ListTrashedFileIDs(ctx, userID)
	if err != nil {
		return 0, err
	}
	roots := make([]uuid.UUID, len(rows))
	for i, id := range rows {
		roots[i] = uuid.UUID(id.Bytes)
	}
	return s.queuePurge(ctx, userID, roots, false)
}

func (s *Service) QueuePurge(ctx context.Context, userID int64, fileID uuid.UUID) error {
	if userID <= 0 || fileID == uuid.Nil {
		return ErrInvalidInput
	}
	if s.lifecycle == nil {
		return ErrLifecycleUnavailable
	}
	if err := lifecycle.RequireWorkersReleased(ctx, s.pool); err != nil {
		return err
	}
	_, err := s.queuePurge(ctx, userID, []uuid.UUID{fileID}, true)
	return err
}

// queuePurge marks parents before children, so the purge sweep finishes what an
// interrupted or failed batch leaves: a child of a pending folder is due for deletion.
func (s *Service) queuePurge(ctx context.Context, userID int64, roots []uuid.UUID, strict bool) (int64, error) {
	batches, planErr := s.planPurge(ctx, userID, roots, strict)
	failures := []error{planErr}
	var count int64
	for i, batch := range batches {
		if err := ctx.Err(); i > 0 && err != nil {
			return count, errors.Join(append(failures, err)...)
		}
		_, marked, err := s.markEntries(ctx, userID, batch, strict, time.Time{})
		count += marked
		failures = append(failures, err)
	}
	return count, errors.Join(failures...)
}

func (s *Service) Purge(ctx context.Context, userID int64, fileID uuid.UUID) error {
	return s.PurgeMany(ctx, userID, []uuid.UUID{fileID})
}

func (s *Service) PurgeMany(ctx context.Context, userID int64, rootIDs []uuid.UUID) error {
	return s.purge(ctx, userID, rootIDs, time.Time{})
}

// PurgeExpired purges like PurgeMany but keeps every root that is in the trash since a
// later time than deletedBefore: its user restored it and trashed it again in the meantime.
func (s *Service) PurgeExpired(ctx context.Context, userID int64, rootIDs []uuid.UUID, deletedBefore time.Time) error {
	if deletedBefore.IsZero() {
		return ErrInvalidInput
	}
	return s.purge(ctx, userID, rootIDs, deletedBefore)
}

func (s *Service) purge(ctx context.Context, userID int64, rootIDs []uuid.UUID, deletedBefore time.Time) error {
	if userID <= 0 || len(rootIDs) == 0 {
		return ErrInvalidInput
	}
	for _, id := range rootIDs {
		if id == uuid.Nil {
			return ErrInvalidInput
		}
	}
	if s.lifecycle == nil {
		return ErrLifecycleUnavailable
	}
	batches, planErr := s.planPurge(ctx, userID, rootIDs, false)
	failures := []error{planErr}
	for i, batch := range batches {
		if err := ctx.Err(); i > 0 && err != nil {
			return errors.Join(append(failures, err)...)
		}
		receipts, _, err := s.markEntries(ctx, userID, batch, false, deletedBefore)
		failures = append(failures, err)
		for start := 0; start < len(receipts); start += purgeRecoveryLimit {
			if err := ctx.Err(); start > 0 && err != nil {
				return errors.Join(append(failures, err)...)
			}
			failures = append(failures, s.lifecycle.Recover(ctx, userID, receipts[start:min(start+purgeRecoveryLimit, len(receipts))]))
		}
	}
	// Children are finalized before the folders that hold them. Eligible siblings
	// finalize even when another target is unknown, protected or failed.
	for i, batch := range slices.Backward(batches) {
		if err := ctx.Err(); i < len(batches)-1 && err != nil {
			return errors.Join(append(failures, err)...)
		}
		failures = append(failures, isolateRoots(ctx, batch, true, func(entries []purgeEntry) error {
			// Finalization is bounded separately: wide subtrees exceed the recovery
			// budget even when each depth batch is a single statement.
			budget, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			return s.finalizePurge(budget, userID, entries)
		}))
	}
	return errors.Join(failures...)
}

const (
	// purgeBatchLimit bounds the catalog rows and the file parts of one purge
	// transaction. Every row adds an event, and the transaction has five seconds.
	purgeBatchLimit = 2000
	// purgeRecoveryLimit is what one five-second recovery budget deletes in ten requests.
	purgeRecoveryLimit = 1000
)

type purgeEntry struct {
	id   uuid.UUID
	root uuid.UUID // topmost requested folder or file, the entry itself for that one
}

// planPurge reads the subtrees of roots and splits them into batches, parents before
// children. It decides nothing: markPurge checks every entry again under the owner lock.
func (s *Service) planPurge(ctx context.Context, userID int64, roots []uuid.UUID, strict bool) ([][]purgeEntry, error) {
	candidates, err := s.queries.ListPurgeCandidates(ctx, sqlcgen.ListPurgeCandidatesParams{UserID: userID, FileIds: pgUUIDs(roots)})
	if err != nil {
		return nil, err
	}
	if strict && len(candidates) == 0 {
		return nil, ErrNotFound
	}
	eligible := make([]pgtype.UUID, 0, len(candidates))
	var retained error
	for _, file := range candidates {
		if file.Status != sqlcgen.FileStatusTrashed && file.Status != sqlcgen.FileStatusDeletionPending {
			retained = ErrNotTrashed
			continue
		}
		eligible = append(eligible, file.ID)
	}
	if len(eligible) == 0 {
		return nil, retained
	}
	rows, err := s.queries.ListPurgeEntries(ctx, sqlcgen.ListPurgeEntriesParams{UserID: userID, RootIds: eligible})
	if err != nil {
		return nil, err
	}
	return purgeBatches(rows), retained
}

func purgeBatches(rows []*sqlcgen.ListPurgeEntriesRow) [][]purgeEntry {
	parts := make(map[uuid.UUID]int64, len(rows))
	for _, row := range rows {
		parts[uuid.UUID(row.ID.Bytes)] = row.Parts
	}
	children := make(map[uuid.UUID][]uuid.UUID)
	queue := make([]purgeEntry, 0, len(rows))
	for _, row := range rows {
		id, parent := uuid.UUID(row.ID.Bytes), uuid.UUID(row.ParentID.Bytes)
		if _, inside := parts[parent]; row.ParentID.Valid && inside {
			children[parent] = append(children[parent], id)
			continue
		}
		queue = append(queue, purgeEntry{id: id, root: id})
	}
	var batches [][]purgeEntry
	start, batchParts := 0, int64(0)
	for i := 0; i < len(queue); i++ {
		entry := queue[i]
		for _, id := range children[entry.id] {
			queue = append(queue, purgeEntry{id: id, root: entry.root})
		}
		if i > start && (i-start == purgeBatchLimit || batchParts+parts[entry.id] > purgeBatchLimit) {
			batches = append(batches, queue[start:i:i])
			start, batchParts = i, 0
		}
		batchParts += parts[entry.id]
	}
	if start < len(queue) {
		batches = append(batches, queue[start:])
	}
	return batches
}

// isolateRoots runs a batch and, when the database refuses one of its rows, runs the
// halves of its roots alone, so that one bad root does not hold back the others. A
// single root that is too large for one transaction is halved by its entries, which
// keeps the parents before their children or, with childrenFirst, behind them.
func isolateRoots(ctx context.Context, batch []purgeEntry, childrenFirst bool, run func([]purgeEntry) error) error {
	err := run(batch)
	if len(batch) == 1 && transactionTooLong(err) {
		return fmt.Errorf("%w: %w", errNoSmallerPurge, err)
	}
	if err == nil || ctx.Err() != nil || !refusedByRow(err) {
		return err
	}
	roots := make(map[uuid.UUID]int)
	for _, entry := range batch {
		if _, seen := roots[entry.root]; !seen {
			roots[entry.root] = len(roots)
		}
	}
	var first, second []purgeEntry
	switch {
	case len(roots) > 1:
		for _, entry := range batch {
			if roots[entry.root] < len(roots)/2 {
				first = append(first, entry)
			} else {
				second = append(second, entry)
			}
		}
	case len(batch) > 1 && transactionTooLong(err):
		first, second = batch[:len(batch)/2], batch[len(batch)/2:]
	default:
		return err
	}
	if childrenFirst {
		first, second = second, first
	}
	if err = isolateRoots(ctx, first, childrenFirst, run); errors.Is(err, errNoSmallerPurge) {
		return err
	}
	return errors.Join(err, isolateRoots(ctx, second, childrenFirst, run))
}

// refusedByRow tells a constraint, a trigger or a transaction bound from a database
// that is not available, where more and smaller transactions would not help.
func refusedByRow(err error) bool {
	if errors.Is(err, lifecycle.ErrReceiptConflict) || transactionTooLong(err) {
		return true
	}
	var refusal *pgconn.PgError
	if !errors.As(err, &refusal) || len(refusal.Code) != 5 {
		return false
	}
	switch refusal.Code[:2] {
	case "22", "23", "54", "P0":
		return true
	}
	return false
}

// transactionTooLong reports a canceled statement or the end of the time that a
// transaction with events has, unless a smaller transaction would end the same way.
func transactionTooLong(err error) bool {
	var refusal *pgconn.PgError
	return !errors.Is(err, errNoSmallerPurge) && errors.As(err, &refusal) && (refusal.Code == "57014" || refusal.Code == "25P04")
}

var errNoSmallerPurge = errors.New("a smaller purge would take too long as well")

// purgeOwnerWait is how long a purge may wait for the owner lock and still blame its size
// when it runs out of time: the five seconds count from the start of the transaction.
const purgeOwnerWait = time.Second

func noSmallerAfter(waited time.Duration, err *error) {
	if waited >= purgeOwnerWait && transactionTooLong(*err) {
		*err = fmt.Errorf("%w: %w", errNoSmallerPurge, *err)
	}
}

// markEntries runs markPurge for a batch in as many transactions as it needs.
func (s *Service) markEntries(ctx context.Context, userID int64, batch []purgeEntry, strict bool, deletedBefore time.Time) (receipts []uuid.UUID, count int64, err error) {
	err = isolateRoots(ctx, batch, false, func(entries []purgeEntry) error {
		staged, marked, err := s.markPurge(ctx, userID, entries, strict, false, deletedBefore)
		if len(entries) == 1 && transactionTooLong(err) {
			// One file has more parts than fit beside its event. Once its status is
			// committed, staging the parts raises no event and has no such limit.
			if _, marked, err = s.markPurge(ctx, userID, entries, strict, true, deletedBefore); err == nil {
				staged, _, err = s.markPurge(ctx, userID, entries, strict, false, deletedBefore)
			}
		}
		receipts = append(receipts, staged...)
		count += marked
		return err
	})
	return receipts, count, err
}

// markPurge moves the entries that are still due for deletion to deletion_pending and
// stages the messages of their parts, unless statusOnly. It returns the receipts to
// recover and the number of rows whose status changed.
func (s *Service) markPurge(ctx context.Context, userID int64, entries []purgeEntry, strict, statusOnly bool, deletedBefore time.Time) (receipts []uuid.UUID, count int64, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback(ctx)
	// A subtree update emits one event per affected row. This transaction-local
	// lane keeps the gate wait and absolute budget but lifts only the row cap.
	// SET LOCAL ends with the transaction, so the pool never inherits it.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return nil, 0, fmt.Errorf("select bulk event lane: %w", err)
	}
	started := time.Now()
	if err = lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, 0, err
	}
	waited := time.Since(started)
	defer noSmallerAfter(waited, &err)
	q := s.queries.WithTx(tx)
	if entries, err = duePurge(ctx, q, userID, entries, strict, deletedBefore); err != nil || len(entries) == 0 {
		return nil, 0, err
	}
	rows := purgeEntryIDs(entries)
	channelIDs, err := q.ListPurgeChannelIDs(ctx, rows)
	if err != nil {
		return nil, 0, err
	}
	if err = lifecycle.LockHierarchyTx(ctx, tx, userID, entryUUIDs(entries), nil, channelIDs...); err != nil {
		return nil, 0, err
	}
	if err = q.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: userID, FileIds: rows}); err != nil {
		return nil, 0, err
	}
	// Upstream 2.0.19 restores and moves without the owner lock. Only what is still due
	// under the row locks may lose its uploads and its messages.
	if entries, err = duePurge(ctx, q, userID, entries, strict, deletedBefore); err != nil || len(entries) == 0 {
		return nil, 0, err
	}
	rows = purgeEntryIDs(entries)
	ids := entryUUIDs(entries)
	if err = s.lifecycle.TerminalizeLockedDestinationsTx(ctx, tx, userID, ids); err != nil {
		return nil, 0, err
	}
	count, err = q.MarkFileIDsDeletionPending(ctx, sqlcgen.MarkFileIDsDeletionPendingParams{UserID: userID, FileIds: rows})
	if err != nil {
		return nil, 0, err
	}
	if !statusOnly {
		if receipts, err = s.stagePurge(ctx, tx, userID, rows); err != nil {
			return nil, 0, err
		}
	}
	if err = s.catalog.CommitFiles(ctx, tx, userID, ids...); err != nil {
		return nil, 0, fmt.Errorf("commit purge mark: %w", err)
	}
	return receipts, count, nil
}

func (s *Service) stagePurge(ctx context.Context, tx pgx.Tx, userID int64, files []pgtype.UUID) ([]uuid.UUID, error) {
	q := s.queries.WithTx(tx)
	if _, err := q.AdoptPurgedLegacyParts(ctx, sqlcgen.AdoptPurgedLegacyPartsParams{UserID: userID, FileIds: files}); err != nil {
		return nil, fmt.Errorf("record parts stored without receipts: %w", err)
	}
	receiptRows, err := q.ListPurgeReceiptIDs(ctx, sqlcgen.ListPurgeReceiptIDsParams{UserID: userID, FileIds: files})
	if err != nil {
		return nil, err
	}
	receipts := make([]uuid.UUID, len(receiptRows))
	for i, id := range receiptRows {
		receipts[i] = uuid.UUID(id.Bytes)
	}
	if len(receipts) > 0 {
		if err := s.lifecycle.StageCleanupTx(ctx, tx, lifecycle.StageCleanupInput{UserID: userID, ReceiptIDs: receipts, PrimaryCode: "file_purge"}); err != nil {
			return nil, err
		}
	}
	return receipts, nil
}

// duePurge returns the entries that are to be deleted now, parents before children: a
// root that is in the trash, since deletedBefore at the latest unless that is zero, and
// everything below an entry that is deleted.
func duePurge(ctx context.Context, q *sqlcgen.Queries, userID int64, entries []purgeEntry, strict bool, deletedBefore time.Time) ([]purgeEntry, error) {
	candidates, err := q.ListPurgeCandidates(ctx, sqlcgen.ListPurgeCandidatesParams{UserID: userID, FileIds: purgeEntryIDs(entries)})
	if err != nil {
		return nil, err
	}
	current := make(map[uuid.UUID]*sqlcgen.ListPurgeCandidatesRow, len(candidates))
	for _, row := range candidates {
		current[uuid.UUID(row.ID.Bytes)] = row
	}
	due := make(map[uuid.UUID]bool, len(entries))
	kept := make([]purgeEntry, 0, len(entries))
	for _, entry := range entries {
		row := current[entry.id]
		if row == nil {
			continue
		}
		expired := deletedBefore.IsZero() || !row.DeletedAt.Time.After(deletedBefore)
		trashed := row.Status == sqlcgen.FileStatusTrashed && expired || row.Status == sqlcgen.FileStatusDeletionPending
		if (entry.id == entry.root && trashed) || row.ParentPending || (row.ParentID.Valid && due[uuid.UUID(row.ParentID.Bytes)]) {
			due[entry.id] = true
			kept = append(kept, entry)
		} else if strict && entry.id == entry.root {
			return nil, ErrNotTrashed
		}
	}
	return kept, nil
}

func (s *Service) finalizePurge(ctx context.Context, userID int64, entries []purgeEntry) (err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// Deleting a subtree emits one event per removed row. This transaction-local
	// lane keeps the gate wait and absolute budget but lifts only the row cap.
	// SET LOCAL ends with the transaction, so the pool never inherits it.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return fmt.Errorf("select bulk event lane: %w", err)
	}
	started := time.Now()
	if err = lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return err
	}
	waited := time.Since(started)
	defer noSmallerAfter(waited, &err)
	q := s.queries.WithTx(tx)
	rows, err := q.LoadFileSubtrees(ctx, sqlcgen.LoadFileSubtreesParams{UserID: userID, FileIds: purgeEntryIDs(entries)})
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(rows))
	byDepth := make(map[int32][]uuid.UUID)
	depths := make([]int32, 0)
	for _, r := range rows {
		id := uuid.UUID(r.ID.Bytes)
		ids = append(ids, id)
		if _, ok := byDepth[r.Depth]; !ok {
			depths = append(depths, r.Depth)
		}
		byDepth[r.Depth] = append(byDepth[r.Depth], id)
	}
	if err = lifecycle.LockHierarchyTx(ctx, tx, userID, ids, nil); err != nil {
		return err
	}
	if err = s.lifecycle.TerminalizeLockedDestinationsTx(ctx, tx, userID, ids); err != nil {
		return err
	}
	if err = q.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: userID, FileIds: pgUUIDs(ids)}); err != nil {
		return err
	}
	if err = q.DeleteAcknowledgedFileParts(ctx, sqlcgen.DeleteAcknowledgedFilePartsParams{UserID: userID, FileIds: pgUUIDs(ids)}); err != nil {
		return err
	}
	if err = q.ClearUploadSessionParentsByFileIDs(ctx, sqlcgen.ClearUploadSessionParentsByFileIDsParams{UserID: userID, FileIds: pgUUIDs(ids)}); err != nil {
		return err
	}
	slices.SortFunc(depths, func(a, b int32) int { return cmp.Compare(b, a) })
	var deleted int64
	for _, depth := range depths {
		count, err := q.DeleteFileCatalogRowsByIDs(ctx, sqlcgen.DeleteFileCatalogRowsByIDsParams{UserID: userID, FileIds: pgUUIDs(byDepth[depth])})
		if err != nil {
			return err
		}
		deleted += count
	}
	var incomplete error
	if deleted != int64(len(ids)) {
		report, err := q.GetPurgeRetentionSummary(ctx, sqlcgen.GetPurgeRetentionSummaryParams{UserID: userID, FileIds: pgUUIDs(ids)})
		if err != nil {
			return err
		}
		incomplete = fmt.Errorf("%w: %w", ErrPurgeIncomplete, logging.Reason(fmt.Sprintf("retained_catalog_rows=%d legacy_ownership_unknown=%d protected=%d pending=%d in_flight=%d exhausted=%d",
			int64(len(ids))-deleted, report.LegacyUnknown, report.Protected, report.Pending, report.InFlight, report.Exhausted)))
		if report.InFlight > 0 && report.InFlight == report.Pending && report.LegacyUnknown+report.Protected+report.Exhausted == 0 {
			incomplete = &lifecycle.DeleteInFlightError{Err: incomplete}
		}
	}
	if err = s.catalog.CommitFiles(ctx, tx, userID, ids...); err != nil {
		return fmt.Errorf("commit purge finalization: %w", err)
	}
	return incomplete
}

func entryUUIDs(entries []purgeEntry) []uuid.UUID {
	ids := make([]uuid.UUID, len(entries))
	for i, entry := range entries {
		ids[i] = entry.id
	}
	return ids
}

func purgeEntryIDs(entries []purgeEntry) []pgtype.UUID { return pgUUIDs(entryUUIDs(entries)) }

func (s *Service) loadTree(ctx context.Context, userID int64, rootID uuid.UUID) ([]treeNode, error) {
	rows, err := s.queries.LoadFileSubtree(ctx, sqlcgen.LoadFileSubtreeParams{
		RootID: dbtypes.UUID(rootID), UserID: userID,
	})
	if err != nil {
		return nil, fmt.Errorf("load file subtree: %w", err)
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	out := make([]treeNode, 0, len(rows))
	for _, row := range rows {
		out = append(out, treeNode{File: sqlcgen.File{
			ID: row.ID, UserID: row.UserID, ParentID: row.ParentID, Name: row.Name,
			Kind: row.Kind, MimeType: row.MimeType,
			Size: row.Size, HashAlgorithm: row.HashAlgorithm, HashValue: row.HashValue,
			Encryption: row.Encryption, EncryptionKeyVersion: row.EncryptionKeyVersion,
			Status: row.Status, ModTime: row.ModTime, Generation: row.Generation,
			CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt, DeletedAt: row.DeletedAt,
		}, Depth: row.Depth})
	}
	return out, nil
}

func pgUUIDs(ids []uuid.UUID) []pgtype.UUID {
	result := make([]pgtype.UUID, len(ids))
	for index, id := range ids {
		result[index] = dbtypes.UUID(id)
	}
	return result
}
