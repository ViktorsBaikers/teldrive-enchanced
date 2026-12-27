package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
)

var (
	ErrNotFound             = errors.New("file not found")
	ErrConflict             = errors.New("file name conflict")
	ErrInvalidName          = errors.New("invalid file name")
	ErrInvalidOwner         = errors.New("invalid owner")
	ErrInvalidParent        = errors.New("invalid parent folder")
	ErrNotAFile             = errors.New("catalog entry is not an active file")
	ErrCycle                = errors.New("folder move would create a cycle")
	ErrPrecondition         = error(logging.Reason("generation precondition failed"))
	ErrParentUnavailable    = errors.New("upload destination folder is unavailable")
	ErrLifecycleUnavailable = error(logging.Reason("catalog lifecycle is not configured"))
	ErrTrashTooLarge        = error(logging.Reason("folder has too many entries to trash it in one step"))
	ErrRestoreTooLarge      = error(logging.Reason("folder has too many entries to restore it in one step"))
)

// A transaction with events has five seconds. A step that runs out of them is blamed on its size
// from largeStep entries on, unless it spent ownerWait or more behind another change: otherwise
// the database was busy, and the same step can succeed later.
const (
	largeStep = 10_000
	ownerWait = time.Second
)

func blameSize(err *error, tooLarge error, entries int, waited time.Duration) {
	var refusal *pgconn.PgError
	if entries >= largeStep && waited < ownerWait && errors.As(*err, &refusal) && (refusal.Code == "57014" || refusal.Code == "25P04") {
		*err = fmt.Errorf("%w (%d): %w", tooLarge, entries, *err)
	}
}

type Service struct {
	pool         *pgxpool.Pool
	queries      *sqlcgen.Queries
	trashQueries *sqlcgen.Queries
	now          func() time.Time
	cache        cache.Cacher
	cacheStripes [64]sync.RWMutex
	lifecycle    *lifecycle.Service
}

func NewService(pool *pgxpool.Pool, c cache.Cacher) *Service {
	return &Service{pool: pool, queries: sqlcgen.New(pool), trashQueries: sqlcgen.New(unnamedStatements{pool}), now: time.Now, cache: c}
}

// unnamedStatements has PostgreSQL plan each query on its own. A large trash is so expensive to list that
// a connection would change the shared statement of the listings to its generic plan, which reads the whole
// drive for every folder.
type unnamedStatements struct{ sqlcgen.DBTX }

func (db unnamedStatements) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	return db.DBTX.Query(ctx, query, append([]any{pgx.QueryExecModeDescribeExec}, args...)...)
}

func (s *Service) listQueries(status sqlcgen.FileStatus) *sqlcgen.Queries {
	if status == sqlcgen.FileStatusTrashed {
		return s.trashQueries
	}
	return s.queries
}

func (s *Service) BindLifecycle(policy *lifecycle.Service) error {
	if policy == nil || s.lifecycle != nil {
		return ErrLifecycleUnavailable
	}
	s.lifecycle = policy
	return nil
}

func (s *Service) cacheKey(parts ...any) string {
	return cache.Key(parts...)
}

func (s *Service) cacheStripe(fileID uuid.UUID) *sync.RWMutex {
	return &s.cacheStripes[int(fileID[15])%len(s.cacheStripes)]
}

type CreateFolderInput struct {
	UserID   int64
	ParentID *uuid.UUID
	Name     string
	ModTime  time.Time
}

func (s *Service) CreateFolder(ctx context.Context, in CreateFolderInput) (*sqlcgen.File, error) {
	if in.UserID <= 0 {
		return nil, ErrInvalidOwner
	}
	if err := dbtypes.CheckDate(&in.ModTime); err != nil {
		return nil, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = lifecycle.LockOwnerTx(ctx, tx, in.UserID); err != nil {
		return nil, err
	}
	q := s.queries.WithTx(tx)
	if err = checkActiveParent(ctx, q, in.UserID, in.ParentID); err != nil {
		return nil, err
	}
	modTime := in.ModTime
	if modTime.IsZero() {
		modTime = s.now().UTC()
	}
	file, err := q.CreateFolder(ctx, sqlcgen.CreateFolderParams{ID: dbtypes.UUID(uuid.New()), UserID: in.UserID, ParentID: dbtypes.OptionalUUID(in.ParentID), Name: in.Name, ModTime: dbtypes.Time(modTime.UTC())})
	if err != nil {
		return nil, classifyWriteError("create folder", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return file, nil
}

func (s *Service) Get(ctx context.Context, userID int64, fileID uuid.UUID) (*sqlcgen.File, error) {
	if userID <= 0 {
		return nil, ErrInvalidOwner
	}
	if s.cache == nil {
		return s.getFile(ctx, userID, fileID)
	}
	stripe := s.cacheStripe(fileID)
	stripe.RLock()
	defer stripe.RUnlock()
	key := s.cacheKey("catalog", "file", userID, fileID.String())
	var cached *sqlcgen.File
	cacheErr := s.cache.Get(ctx, key, &cached)
	if cacheErr == nil && cached != nil && cached.Kind != sqlcgen.FileKindFolder {
		return cached, nil
	}
	if cacheErr != nil && !errors.Is(cacheErr, cache.ErrNotFound) {
		return nil, cacheErr
	}
	if cacheErr == nil && cached != nil {
		_ = s.cache.Delete(ctx, key)
	}
	file, err := s.getFile(ctx, userID, fileID)
	if err != nil {
		return nil, err
	}
	// Folder sizes are recomputed by a background rollup; never serve them from
	// an unbounded cache entry.
	if file.Kind != sqlcgen.FileKindFolder {
		_ = s.cache.Set(ctx, key, &file, 0)
	}
	return file, nil
}

func (s *Service) getFile(ctx context.Context, userID int64, fileID uuid.UUID) (*sqlcgen.File, error) {
	file, err := s.queries.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{
		FileID: dbtypes.UUID(fileID),
		UserID: userID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get file: %w", err)
	}
	return file, nil
}

// GetPublic returns an active file by ID without owner authentication.
// Callers must restrict its use to explicitly public file-content requests.
func (s *Service) GetPublic(ctx context.Context, fileID uuid.UUID) (*sqlcgen.File, error) {
	file, err := s.queries.GetPublicFileByID(ctx, dbtypes.UUID(fileID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get public file: %w", err)
	}
	return file, nil
}

func (s *Service) GetViewState(ctx context.Context, userID int64, fileID uuid.UUID) (*sqlcgen.FileViewState, error) {
	state, err := s.queries.GetFileViewState(ctx, sqlcgen.GetFileViewStateParams{
		UserID: userID, FileID: dbtypes.UUID(fileID),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get file view state: %w", err)
	}
	return state, nil
}

func (s *Service) UpsertViewState(ctx context.Context, userID int64, fileID uuid.UUID, kind string, position, preferences, bookmarks []byte) (*sqlcgen.FileViewState, error) {
	state, err := s.queries.UpsertFileViewState(ctx, sqlcgen.UpsertFileViewStateParams{
		UserID: userID, FileID: dbtypes.UUID(fileID), ViewerKind: kind,
		Position: position, Preferences: preferences, Bookmarks: bookmarks,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("upsert file view state: %w", err)
	}
	return state, nil
}

func (s *Service) DeleteViewState(ctx context.Context, userID int64, fileID uuid.UUID) error {
	if _, err := s.queries.DeleteFileViewState(ctx, sqlcgen.DeleteFileViewStateParams{
		UserID: userID, FileID: dbtypes.UUID(fileID),
	}); err != nil {
		return fmt.Errorf("delete file view state: %w", err)
	}
	return nil
}

// Parts returns finalized Telegram parts for an active file owned by userID.
func (s *Service) Parts(ctx context.Context, userID int64, fileID uuid.UUID) ([]*sqlcgen.FilePart, error) {
	file, err := s.Get(ctx, userID, fileID)
	if err != nil {
		return nil, err
	}
	if file.Kind != sqlcgen.FileKindFile || file.Status != sqlcgen.FileStatusActive {
		return nil, ErrNotAFile
	}
	if s.cache != nil {
		stripe := s.cacheStripe(fileID)
		stripe.RLock()
		defer stripe.RUnlock()
		key := s.cacheKey("catalog", "parts", fileID.String())
		return cache.Fetch(ctx, s.cache, key, 0, func() ([]*sqlcgen.FilePart, error) {
			parts, err := s.queries.ListFileParts(ctx, dbtypes.UUID(fileID))
			if err != nil {
				return nil, fmt.Errorf("list file parts: %w", err)
			}
			return parts, nil
		})
	}
	parts, err := s.queries.ListFileParts(ctx, dbtypes.UUID(fileID))
	if err != nil {
		return nil, fmt.Errorf("list file parts: %w", err)
	}
	return parts, nil
}

func (s *Service) UpdatePartSizes(ctx context.Context, fileID uuid.UUID, partNo int32, plainSize, storedSize int64) error {
	_, err := s.queries.UpdateFilePartSizes(ctx, sqlcgen.UpdateFilePartSizesParams{
		FileID: dbtypes.UUID(fileID), PartNo: partNo,
		PlainSize: dbtypes.Int8(plainSize), StoredSize: dbtypes.Int8(storedSize),
	})
	if err != nil {
		return fmt.Errorf("update file part sizes: %w", err)
	}
	if s.cache != nil {
		stripe := s.cacheStripe(fileID)
		stripe.Lock()
		_ = s.cache.Delete(ctx, s.cacheKey("catalog", "parts", fileID.String()))
		stripe.Unlock()
	}
	return nil
}

func (s *Service) UpdatePartSizesMany(ctx context.Context, fileID uuid.UUID, sizes map[int32][2]int64) error {
	if len(sizes) == 0 {
		return nil
	}
	type partSizeRecord struct {
		PartNo     int32 `json:"part_no"`
		PlainSize  int64 `json:"plain_size"`
		StoredSize int64 `json:"stored_size"`
	}
	records := make([]partSizeRecord, 0, len(sizes))
	for partNo, partSizes := range sizes {
		records = append(records, partSizeRecord{PartNo: partNo, PlainSize: partSizes[0], StoredSize: partSizes[1]})
	}
	encoded, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("encode file part sizes: %w", err)
	}
	_, err = s.queries.UpdateFilePartSizesMany(ctx, sqlcgen.UpdateFilePartSizesManyParams{
		FileID: dbtypes.UUID(fileID), Parts: encoded,
	})
	if err != nil {
		return fmt.Errorf("update file part sizes: %w", err)
	}
	if s.cache != nil {
		stripe := s.cacheStripe(fileID)
		stripe.Lock()
		_ = s.cache.Delete(ctx, s.cacheKey("catalog", "parts", fileID.String()))
		stripe.Unlock()
	}
	return nil
}

type ListInput struct {
	UserID        int64
	Scope         string
	ScopeFolderID *uuid.UUID
	ParentID      *uuid.UUID
	Path          string
	Status        sqlcgen.FileStatus
	Kind          *sqlcgen.FileKind
	Search        string
	SearchType    string
	Categories    []string
	UpdatedAfter  *time.Time
	UpdatedBefore *time.Time
	Sort          string
	Order         string
	AfterName     string
	AfterValue    string
	AfterID       *uuid.UUID
	AfterFolder   *bool // whether AfterID is a folder; if nil, that row must still exist
	Limit         int32
	Bookmarked    bool
	Encrypted     *bool
}

// releaseWords returns the words of a release name such as Some.Film.1950.WEBDL-1080p, in which dots
// or underscores stand for the spaces of the file name. Names that resemble one that long are too
// many, while shorter searches find what they mean by resemblance. If no name has all the words, the
// search stays as it is. Words are found anywhere in a name, so without two longer ones they fit too many.
func releaseWords(in ListInput) string {
	if in.SearchType == "regex" || strings.ContainsFunc(strings.TrimSpace(in.Search), unicode.IsSpace) {
		return ""
	}
	words := strings.FieldsFunc(in.Search, func(r rune) bool { return r == '.' || r == '_' })
	long := 0
	afterLetter := false
	var text strings.Builder
	for i, word := range words {
		if utf8.RuneCountInString(word) >= 4 {
			long++
		}
		first, size := utf8.DecodeRuneInString(word)
		letter := size == len(word) && unicode.IsLetter(first)
		if letter && afterLetter { // S.W.A.T has its dots in the file name too
			text.WriteByte('.')
		} else if i > 0 {
			text.WriteByte(' ')
		}
		text.WriteString(word)
		afterLetter = letter
	}
	if len(words) < 3 || long < 2 {
		return ""
	}
	return strings.TrimSpace(text.String())
}

func (s *Service) List(ctx context.Context, in ListInput) ([]*sqlcgen.File, error) {
	if in.UserID <= 0 {
		return nil, ErrInvalidOwner
	}
	if words := releaseWords(in); words != "" {
		byWords := in
		byWords.Search = words
		files, err := s.List(ctx, byWords)
		if err != nil || len(files) > 0 {
			return files, err
		}
		if in.AfterID != nil { // the end of the list by words, unless the pages before were another list
			byWords.AfterID, byWords.AfterName, byWords.AfterValue, byWords.AfterFolder, byWords.Limit = nil, "", "", nil, 1
			if files, err = s.List(ctx, byWords); err != nil || len(files) > 0 {
				return nil, err
			}
		}
	}
	if in.Bookmarked {
		if in.Status != "" && in.Status != sqlcgen.FileStatusActive || in.ParentID != nil || strings.TrimSpace(in.Path) != "" {
			return nil, ErrInvalidParent
		}
		in.Scope = "drive"
	}
	if in.ParentID != nil && strings.TrimSpace(in.Path) != "" {
		return nil, ErrInvalidParent
	}
	if in.Scope == "" {
		in.Scope = "folder"
	}
	if in.Scope != "folder" && in.Scope != "drive" && in.Scope != "recursive" {
		return nil, ErrInvalidParent
	}
	if in.Scope != "folder" {
		if in.Status != "" && in.Status != sqlcgen.FileStatusActive || in.ParentID != nil || strings.TrimSpace(in.Path) != "" {
			return nil, ErrInvalidParent
		}
		if in.Scope == "drive" && in.ScopeFolderID != nil {
			return nil, ErrInvalidParent
		}
		if in.Scope == "recursive" && in.ScopeFolderID != nil {
			if _, err := s.queries.GetActiveFolderForUser(ctx, sqlcgen.GetActiveFolderForUserParams{FolderID: dbtypes.UUID(*in.ScopeFolderID), UserID: in.UserID}); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return nil, ErrInvalidParent
				}
				return nil, fmt.Errorf("validate recursive folder: %w", err)
			}
		}
	}
	if strings.TrimSpace(in.Path) != "" {
		resolved, err := s.ResolveFolderPath(ctx, in.UserID, nil, in.Path)
		if err != nil {
			return nil, err
		}
		in.ParentID = resolved
	}
	if in.Status == "" {
		in.Status = sqlcgen.FileStatusActive
	}
	if in.SearchType == "" {
		in.SearchType = "text"
	}
	if in.SearchType == "text" {
		in.Search = dbtypes.LikeLiteral(in.Search)
	}
	if in.Sort == "" {
		in.Sort = "name"
	}
	if in.Order == "" {
		in.Order = "asc"
	}
	if in.AfterID != nil && in.AfterName == "" { // every page token has the name; without it the row would come from the whole drive
		return nil, ErrInvalidParent
	}
	if in.AfterID != nil && in.AfterFolder == nil {
		last, err := s.queries.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{FileID: dbtypes.UUID(*in.AfterID), UserID: in.UserID})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrInvalidParent
		}
		if err != nil {
			return nil, fmt.Errorf("find the last listed file: %w", err)
		}
		in.AfterFolder = new(last.Kind == sqlcgen.FileKindFolder)
	}
	if in.Bookmarked || in.Encrypted != nil || in.Scope != "folder" || len(in.Categories) > 0 || in.UpdatedAfter != nil || in.UpdatedBefore != nil || in.SearchType != "text" || in.Sort != "name" || in.Order != "asc" || in.AfterValue != "" {
		return s.listAdvanced(ctx, in)
	}
	var kind sqlcgen.NullFileKind
	if in.Kind != nil {
		kind = sqlcgen.NullFileKind{FileKind: *in.Kind, Valid: true}
	}
	var search pgtype.Text
	if strings.TrimSpace(in.Search) != "" {
		search = dbtypes.Text(in.Search)
	}
	var afterName pgtype.Text
	var afterID pgtype.UUID
	if in.AfterName != "" && in.AfterID != nil {
		afterName = dbtypes.Text(in.AfterName)
		afterID = dbtypes.UUID(*in.AfterID)
	}
	items, err := s.listQueries(in.Status).ListFiles(ctx, sqlcgen.ListFilesParams{
		UserID:      in.UserID,
		ParentID:    dbtypes.OptionalUUID(in.ParentID),
		Status:      in.Status,
		Kind:        kind,
		Search:      search,
		AfterName:   afterName,
		AfterID:     afterID,
		AfterFolder: dbtypes.OptionalBool(in.AfterFolder),
		PageSize:    in.Limit,
	})
	if err != nil {
		return nil, fmt.Errorf("list files: %w", err)
	}
	return items, nil
}

// BookmarkFiles adds active files and folders to the user's bookmarks.
func (s *Service) BookmarkFiles(ctx context.Context, userID int64, fileIDs []uuid.UUID) error {
	if userID <= 0 {
		return ErrInvalidOwner
	}
	if len(fileIDs) == 0 || len(fileIDs) > 500 {
		return ErrNotFound
	}
	unique := make(map[uuid.UUID]struct{}, len(fileIDs))
	ids := make([]uuid.UUID, 0, len(fileIDs))
	for _, id := range fileIDs {
		if id == uuid.Nil {
			return ErrNotFound
		}
		if _, exists := unique[id]; exists {
			continue
		}
		unique[id] = struct{}{}
		ids = append(ids, id)
	}
	pgIDs := pgUUIDs(ids)
	count, err := s.queries.CountBookmarkableFiles(ctx, sqlcgen.CountBookmarkableFilesParams{UserID: userID, FileIds: pgIDs})
	if err != nil {
		return fmt.Errorf("validate bookmark files: %w", err)
	}
	if int(count) != len(ids) {
		return ErrNotFound
	}
	if err := s.queries.AddFileBookmarks(ctx, sqlcgen.AddFileBookmarksParams{UserID: userID, FileIds: pgIDs}); err != nil {
		return fmt.Errorf("add file bookmarks: %w", err)
	}
	return nil
}

// RemoveFileBookmarks removes bookmarks owned by the user. Missing bookmarks are ignored.
func (s *Service) RemoveFileBookmarks(ctx context.Context, userID int64, fileIDs []uuid.UUID) error {
	if userID <= 0 {
		return ErrInvalidOwner
	}
	if len(fileIDs) == 0 || len(fileIDs) > 500 {
		return ErrNotFound
	}
	if err := s.queries.RemoveFileBookmarks(ctx, sqlcgen.RemoveFileBookmarksParams{UserID: userID, FileIds: pgUUIDs(fileIDs)}); err != nil {
		return fmt.Errorf("remove file bookmarks: %w", err)
	}
	return nil
}

func (s *Service) Rename(ctx context.Context, userID int64, fileID uuid.UUID, expectedGeneration *int64, rawName string) (*sqlcgen.File, error) {
	if userID <= 0 {
		return nil, ErrInvalidOwner
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, err
	}
	q := s.queries.WithTx(tx)
	current, err := q.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{UserID: userID, FileID: dbtypes.UUID(fileID)})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	parent, _ := dbtypes.GoogleUUID(current.ParentID)
	var parentID *uuid.UUID
	if current.ParentID.Valid {
		parentID = &parent
	}
	if err = checkActiveParent(ctx, q, userID, parentID); err != nil {
		return nil, err
	}
	file, err := q.UpdateFileMetadata(ctx, sqlcgen.UpdateFileMetadataParams{
		Name:               dbtypes.Text(rawName),
		FileID:             dbtypes.UUID(fileID),
		UserID:             userID,
		ExpectedGeneration: dbtypes.OptionalInt8(expectedGeneration),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		if expectedGeneration != nil {
			return nil, ErrPrecondition
		}
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, classifyWriteError("rename file", err)
	}
	if err = s.CommitFiles(ctx, tx, userID, fileID); err != nil {
		return nil, err
	}
	return file, nil
}

func (s *Service) Move(ctx context.Context, userID int64, fileID uuid.UUID, parentID *uuid.UUID, expectedGeneration *int64) (*sqlcgen.File, error) {
	return s.MoveWithPolicy(ctx, userID, fileID, parentID, expectedGeneration, "fail")
}

func (s *Service) Trash(ctx context.Context, userID int64, fileID uuid.UUID) (*sqlcgen.File, error) {
	items, err := s.BulkTrash(ctx, userID, []uuid.UUID{fileID})
	if err != nil {
		return nil, err
	}
	for _, item := range items {
		if id, ok := fileUUID(item); ok && id == fileID {
			return item, nil
		}
	}
	return nil, ErrNotFound
}

func (s *Service) Restore(ctx context.Context, userID int64, fileID uuid.UUID) (*sqlcgen.File, error) {
	file, _, err := s.RestoreSubtree(ctx, userID, fileID)
	return file, err
}

// RestoreSubtree also returns the older copies of a name that stay in the trash: a folder can take
// only one of them, and that is the one deleted last. Each is an entry of its own in the trash now.
func (s *Service) RestoreSubtree(ctx context.Context, userID int64, fileID uuid.UUID) (_ *sqlcgen.File, _ []*sqlcgen.File, err error) {
	if userID <= 0 {
		return nil, nil, ErrInvalidOwner
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx)
	// Each entry that was in the trash before its folder has an event; lift only the row cap.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return nil, nil, fmt.Errorf("select bulk event lane: %w", err)
	}
	begun := time.Now()
	if err = lifecycle.LockOwnerTx(ctx, tx, userID); err != nil {
		return nil, nil, err
	}
	waited := time.Since(begun)
	q := s.queries.WithTx(tx)
	current, err := q.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{UserID: userID, FileID: dbtypes.UUID(fileID)})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	if current.ParentID.Valid {
		parent := uuid.UUID(current.ParentID.Bytes)
		if err = checkActiveParent(ctx, q, userID, &parent); err != nil {
			return nil, nil, err
		}
	}
	subtree, err := q.ListLifecycleSubtreeIDs(ctx, sqlcgen.ListLifecycleSubtreeIDsParams{UserID: userID, RootIds: []pgtype.UUID{dbtypes.UUID(fileID)}})
	if err != nil {
		return nil, nil, err
	}
	defer func() { blameSize(&err, ErrRestoreTooLarge, len(subtree), waited) }()
	if err = q.LockCatalogRowsForLifecycle(ctx, sqlcgen.LockCatalogRowsForLifecycleParams{UserID: userID, FileIds: subtree}); err != nil {
		return nil, nil, err
	}
	if err = q.SetEventRestoredRoot(ctx, sqlcgen.SetEventRestoredRootParams{FileID: dbtypes.UUID(fileID), UserID: userID}); err != nil {
		return nil, nil, fmt.Errorf("select restored root for events: %w", err)
	}
	files, err := q.RestoreFileSubtree(ctx, sqlcgen.RestoreFileSubtreeParams{FileID: dbtypes.UUID(fileID), UserID: userID})
	if err != nil {
		return nil, nil, classifyWriteError("restore file subtree", err)
	}
	if len(files) == 0 {
		file, err := q.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{
			FileID: dbtypes.UUID(fileID), UserID: userID,
		})
		if err == nil && file.Status == sqlcgen.FileStatusTrashed {
			return nil, nil, ErrConflict
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, fmt.Errorf("load restore root: %w", err)
		}
		return nil, nil, ErrNotFound
	}
	var root *sqlcgen.File
	var olderCopies []*sqlcgen.File
	ids := make([]uuid.UUID, 0, len(files))
	for _, file := range files {
		id, ok := fileUUID(file)
		if !ok {
			return nil, nil, ErrNotFound
		}
		ids = append(ids, id)
		if id == fileID {
			root = file
		} else if file.Status == sqlcgen.FileStatusTrashed {
			olderCopies = append(olderCopies, file)
		}
	}
	if root == nil {
		return nil, nil, ErrNotFound
	}
	if err = s.CommitFiles(ctx, tx, userID, ids...); err != nil {
		return nil, nil, err
	}
	return root, olderCopies, nil
}

// CommitFiles commits a change of these files and drops their cache entries even when the
// commit fails: the change may be made and only the answer lost.
func (s *Service) CommitFiles(ctx context.Context, tx pgx.Tx, userID int64, fileIDs ...uuid.UUID) error {
	err := tx.Commit(ctx)
	s.InvalidateFiles(ctx, userID, fileIDs...)
	return err
}

func (s *Service) InvalidateFiles(ctx context.Context, userID int64, fileIDs ...uuid.UUID) {
	if s.cache == nil || userID <= 0 {
		return
	}
	for _, fileID := range fileIDs {
		if fileID == uuid.Nil {
			continue
		}
		stripe := s.cacheStripe(fileID)
		stripe.Lock()
		_ = s.cache.Delete(ctx,
			s.cacheKey("catalog", "file", userID, fileID.String()),
			s.cacheKey("catalog", "parts", fileID.String()),
		)
		stripe.Unlock()
	}
}

func classifyWriteError(action string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrConflict
	}
	return fmt.Errorf("%s: %w", action, err)
}

func checkActiveParent(ctx context.Context, q *sqlcgen.Queries, userID int64, parentID *uuid.UUID) error {
	if parentID == nil {
		return nil
	}
	active, err := q.IsLifecycleDestinationActive(ctx, sqlcgen.IsLifecycleDestinationActiveParams{UserID: userID, ParentID: dbtypes.UUID(*parentID)})
	if err != nil {
		return err
	}
	if !active {
		return ErrParentUnavailable
	}
	return nil
}

type CheckActiveImportResultInput struct {
	UserID               int64
	FileID               uuid.UUID
	ParentID             *uuid.UUID
	Encryption           bool
	EncryptionKeyVersion *int32
}

// CheckActiveImportResultTx composes with source selection; it never starts a nested transaction.
func (s *Service) CheckActiveImportResultTx(ctx context.Context, tx pgx.Tx, in CheckActiveImportResultInput) (*sqlcgen.File, error) {
	if in.UserID <= 0 || in.FileID == uuid.Nil || tx == nil {
		return nil, ErrInvalidOwner
	}
	if err := lifecycle.LockOwnerTx(ctx, tx, in.UserID); err != nil {
		return nil, err
	}
	q := s.queries.WithTx(tx)
	if err := checkActiveParent(ctx, q, in.UserID, in.ParentID); err != nil {
		return nil, err
	}
	file, err := q.GetFileForUser(ctx, sqlcgen.GetFileForUserParams{UserID: in.UserID, FileID: dbtypes.UUID(in.FileID)})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if file.Status != sqlcgen.FileStatusActive || file.Kind != sqlcgen.FileKindFile || file.ParentID != dbtypes.OptionalUUID(in.ParentID) {
		return nil, ErrParentUnavailable
	}
	if file.Encryption != in.Encryption || file.EncryptionKeyVersion != dbtypes.OptionalInt4(in.EncryptionKeyVersion) {
		return nil, ErrConflict
	}
	return file, nil
}

func (s *Service) CheckActiveImportResult(ctx context.Context, in CheckActiveImportResultInput) (*sqlcgen.File, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	file, err := s.CheckActiveImportResultTx(ctx, tx, in)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return file, nil
}
