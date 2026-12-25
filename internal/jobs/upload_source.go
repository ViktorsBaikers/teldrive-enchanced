package jobs

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"golang.org/x/sync/errgroup"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
	"github.com/tgdrive/teldrive/v2/internal/treehash"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

const (
	skipExcluded     = "excluded"
	skipBelowMinSize = "below_min_size"
	skipAboveMaxSize = "above_max_size"
)

var (
	errInvalidUploadSource = errors.New("invalid upload source")
	errSourceTimeout       = errors.New("the server did not answer in time")
	errSourceSizeChanged   = fmt.Errorf("%w: source size changed since the import was queued; start a new import", errInvalidUploadSource)
)

const (
	UploadBatchKind    = "teldrive_upload_batch"
	UploadSourceKind   = "teldrive_upload_source"
	UploadQueue        = "uploads"
	uploadChunkBlock   = int64(16 * 1024 * 1024)
	minUploadChunk     = int64(64 * 1024 * 1024)
	maxUploadChunk     = int64(2000 * 1024 * 1024)
	defaultUploadChunk = int64(512 * 1024 * 1024)
)

type UploadSource struct {
	Type            string            `json:"type"`
	Path            string            `json:"path,omitempty"`
	URL             string            `json:"url,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	DestinationPath string            `json:"destination_path,omitempty"`
	Exclude         []string          `json:"exclude,omitempty"`
}

type UploadBatchArgs struct {
	BatchID         string            `json:"batch_id"`
	UserID          int64             `json:"user_id"`
	Destination     string            `json:"destination,omitempty"`
	ParentID        string            `json:"parent_id,omitempty"`
	Sources         []UploadSource    `json:"sources"`
	Headers         map[string]string `json:"headers,omitempty"`
	Exclude         []string          `json:"exclude,omitempty"`
	MinSize         string            `json:"min_size,omitempty"`
	MaxSize         string            `json:"max_size,omitempty"`
	PartConcurrency int               `json:"part_concurrency,omitempty"`
	ChunkSize       int64             `json:"chunk_size,omitempty"`
	Encryption      bool              `json:"encryption,omitempty"`
}

func (UploadBatchArgs) Kind() string { return UploadBatchKind }
func (UploadBatchArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: UploadQueue, MaxAttempts: 3}
}

type UploadFileSource struct {
	Type            string            `json:"type"`
	Location        string            `json:"location"`
	Headers         map[string]string `json:"headers,omitempty"`
	DestinationPath string            `json:"destination_path"`
	Size            int64             `json:"size"`
	ModTime         time.Time         `json:"mod_time"`
	HasModTime      bool              `json:"has_mod_time"`
	MIMEType        string            `json:"mime_type,omitempty"`
	Validator       string            `json:"validator,omitempty"`
}

type UploadSourceArgs struct {
	BatchID         string           `json:"batch_id" river:"unique"`
	SourceIndex     int              `json:"source_index" river:"unique"`
	UserID          int64            `json:"user_id"`
	ParentID        string           `json:"parent_id,omitempty"`
	Source          UploadFileSource `json:"source"`
	PartConcurrency int              `json:"part_concurrency"`
	ChunkSize       int64            `json:"chunk_size"`
	Encryption      bool             `json:"encryption,omitempty"`
}

func (UploadSourceArgs) Kind() string { return UploadSourceKind }
func (UploadSourceArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: UploadQueue, MaxAttempts: 5, UniqueOpts: river.UniqueOpts{ByArgs: true}}
}

type UploadBatchWorker struct {
	river.WorkerDefaults[UploadBatchArgs]
	pool             *pgxpool.Pool
	uploads          *uploads.Service
	httpClient       *http.Client
	catalog          *catalog.Service
	localImportRoots []string
	commit           func(context.Context, pgx.Tx) error
}

func NewUploadBatchWorker(pool *pgxpool.Pool, httpClient *http.Client, catalogService *catalog.Service, uploadService *uploads.Service, localImportRoots ...[]string) *UploadBatchWorker {
	if httpClient == nil {
		httpClient = NewUploadHTTPClient()
	}
	var roots []string
	if len(localImportRoots) > 0 {
		roots = append([]string(nil), localImportRoots[0]...)
	}
	return &UploadBatchWorker{pool: pool, uploads: uploadService, httpClient: httpClient, catalog: catalogService, localImportRoots: roots, commit: func(ctx context.Context, tx pgx.Tx) error { return tx.Commit(ctx) }}
}

func (w *UploadBatchWorker) Timeout(*river.Job[UploadBatchArgs]) time.Duration { return time.Hour }

func (w *UploadBatchWorker) Work(ctx context.Context, job *river.Job[UploadBatchArgs]) (workErr error) {
	if w == nil || w.pool == nil || w.uploads == nil || w.catalog == nil || job == nil || job.JobRow == nil || job.ID <= 0 {
		return ErrRuntimeNotConfigured
	}
	defer func() {
		if errors.Is(workErr, uploads.ErrParentUnavailable) || errors.Is(workErr, catalog.ErrParentUnavailable) {
			workErr = river.JobCancel(workErr)
		}
	}()
	if job.Args.UserID <= 0 || job.Args.BatchID == "" {
		return errInvalidUploadSource
	}
	args, err := canonicalUploadBatchArgs(job.Args)
	if err != nil {
		return err
	}
	batchID := uuid.MustParse(args.BatchID)
	fingerprint, err := uploadBatchFingerprint(args)
	if err != nil {
		return err
	}
	batch, err := w.uploads.GetImportBatch(ctx, args.UserID, batchID, job.ID)
	if err != nil {
		return err
	}
	if !bytes.Equal(batch.RequestFingerprint, fingerprint[:]) {
		return lifecycle.ErrRequestMismatch
	}
	if batch.TerminalFailureCode.Valid {
		return river.JobCancel(uploads.ErrParentUnavailable)
	}
	// Validate persisted Q pins even on a dispatched replay, without resolving paths.
	pins, err := sqlcgen.New(w.pool).ListImportDestinationPins(ctx, sqlcgen.ListImportDestinationPinsParams{UserID: args.UserID, BatchID: dbtypes.UUID(batchID)})
	if err != nil {
		return err
	}
	if len(pins) != len(args.Sources)+1 {
		return lifecycle.ErrRequestMismatch
	}
	for i, pin := range pins {
		if pin.DestinationOrdinal != int32(i)-1 || pin.AnchorIsRoot == pin.AnchorID.Valid || len(pin.SpecFingerprint) != 32 || len(pin.RemainderFingerprint) != 32 || pin.RemainderSegments < 0 {
			return lifecycle.ErrRequestMismatch
		}
	}
	if batch.Dispatched {
		return nil
	}
	client, err := river.ClientFromContextSafely[pgx.Tx](ctx)
	if err != nil {
		return fmt.Errorf("get River client: %w", err)
	}
	filter, err := newUploadFilter(args.Exclude, args.MinSize, args.MaxSize)
	if err != nil {
		return err
	}
	concurrency := args.PartConcurrency
	if concurrency <= 0 {
		concurrency = 4
	}
	if concurrency > 16 {
		return errInvalidUploadSource
	}
	chunkSize, err := normalizeUploadChunkSize(args.ChunkSize)
	if err != nil {
		return err
	}
	expanded, failures, err := w.expandAll(ctx, args, filter)
	if err != nil {
		return err
	}
	var sources []UploadFileSource
	var destinations []uploads.ImportSourceDestination
	for ordinal, files := range expanded {
		for _, file := range files {
			if len(sources) >= math.MaxInt32 {
				return errInvalidUploadSource
			}
			directory, _ := path.Split(file.DestinationPath)
			destinations = append(destinations, uploads.ImportSourceDestination{AttemptID: uuid.New(), SourceIndex: int32(len(sources)), DestinationOrdinal: int32(ordinal), Directory: strings.TrimSuffix(directory, "/")})
			sources = append(sources, file)
		}
	}
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollbackJobTransaction(tx, &workErr)
	// Each new folder emits an event, and an import may need more of them than the row cap allows.
	if _, err = tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		return fmt.Errorf("select bulk event lane: %w", err)
	}
	if err = lifecycle.LockOwnerTx(ctx, tx, args.UserID); err != nil {
		return err
	}
	base, err := parseOptionalUUID(args.ParentID)
	if err != nil {
		return err
	}
	reservation, err := w.uploads.ReserveImportBatchTx(ctx, tx, uploads.ReserveImportBatchInput{
		UserID: args.UserID, BatchID: batchID, OriginJobID: job.ID, RequestFingerprint: fingerprint,
		BaseParentID: base, Destination: args.Destination, SourceDestinations: uploadBatchSourceDestinations(args), Sources: destinations,
	})
	if err != nil {
		return err
	}
	if reservation.Dispatched {
		return nil
	}
	if len(reservation.Sources) != len(sources) {
		return lifecycle.ErrRequestMismatch
	}
	params := make([]river.InsertManyParams, len(sources))
	for i, destination := range reservation.Sources {
		parent := ""
		if destination.ParentID != nil {
			parent = destination.ParentID.String()
		}
		params[i] = river.InsertManyParams{Args: UploadSourceArgs{BatchID: args.BatchID, SourceIndex: int(destination.SourceIndex), UserID: args.UserID, ParentID: parent, Source: sources[i], PartConcurrency: concurrency, ChunkSize: chunkSize, Encryption: args.Encryption},
			InsertOpts: &river.InsertOpts{Metadata: importJobMetadata(args.UserID, sources[i].DestinationPath, 0)}}
	}
	children := make([]uploads.ImportChild, len(params))
	if len(params) > 0 {
		results, insertErr := client.InsertManyTx(ctx, tx, params)
		if insertErr != nil {
			return fmt.Errorf("insert upload source jobs: %w", insertErr)
		}
		if len(results) != len(params) {
			return errors.New("upload source insert returned wrong child count")
		}
		for i, result := range results {
			if result == nil || result.Job == nil || result.Job.ID <= 0 {
				return errors.New("upload source insert returned no positive job ID")
			}
			children[i] = uploads.ImportChild{AttemptID: reservation.Sources[i].AttemptID, SourceIndex: reservation.Sources[i].SourceIndex, JobID: result.Job.ID}
		}
	}
	if err = w.uploads.RecordImportChildrenTx(ctx, tx, uploads.RecordImportChildrenInput{UserID: args.UserID, BatchID: batchID, OriginJobID: job.ID, Destinations: reservation, Children: children}); err != nil {
		return err
	}
	output := UploadBatchOutput{Sources: len(args.Sources), Read: len(args.Sources), Files: len(sources)}
	missed := args
	missed.Sources = nil
	for ordinal, failure := range failures {
		if failure == nil {
			continue
		}
		missed.Sources = append(missed.Sources, args.Sources[ordinal])
		output.Read--
		output.Failed = append(output.Failed, UploadBatchFailure{Source: ordinal + 1, Name: importSourceName(args.Sources[ordinal]), Reason: failure.reason, Error: failure.err.Error()})
	}
	// An import of its own tries each missed source again, so that a retry reads no other source.
	inserted, err := insertSourceImportsTx(ctx, tx, client, w.uploads, missed, job.ID)
	if err != nil {
		return fmt.Errorf("insert imports of the sources that failed: %w", err)
	}
	for i, id := range inserted {
		if id > 0 {
			output.Failed[i].JobID = strconv.FormatInt(id, 10)
		}
	}
	if _, err = client.JobUpdateTx(ctx, tx, job.ID, &river.JobUpdateParams{Output: output}); err != nil {
		return fmt.Errorf("record import output: %w", err)
	}
	if err = w.commit(ctx, tx); err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return fmt.Errorf("commit import dispatch: %w", err)
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	committed, readErr := w.uploads.GetImportBatch(readCtx, args.UserID, batchID, job.ID)
	if readErr != nil {
		return errors.Join(fmt.Errorf("commit import dispatch: %w", err), readErr)
	}
	if committed.TerminalFailureCode.Valid {
		return errors.Join(err, river.JobCancel(uploads.ErrParentUnavailable))
	}
	if committed.Dispatched && bytes.Equal(committed.RequestFingerprint, fingerprint[:]) {
		return nil
	}
	return fmt.Errorf("commit import dispatch: %w", err)
}

// UploadBatchOutput tells how many sources of an import could be read. Each other one has a job of its own.
type UploadBatchOutput struct {
	Sources int                  `json:"sources"`
	Read    int                  `json:"read"`
	Files   int                  `json:"files"`
	Failed  []UploadBatchFailure `json:"failed,omitempty"`
}

type UploadBatchFailure struct {
	Source int    `json:"source"`
	Name   string `json:"name"`
	Reason string `json:"reason"`
	Error  string `json:"error"`
	JobID  string `json:"jobId,omitempty"`
}

const (
	sourceReaders        = 4 // a host that does not answer takes up to 30 seconds
	sourceFailedText     = "import source failed: "
	sourceNotFound       = "not_found"
	sourceRefused        = "refused"
	sourceUnreachable    = "unreachable"
	sourceNotAsked       = "not_asked"
	sourceCertificate    = "certificate"
	sourcePrivateAddress = "private_address"
	sourceNoLength       = "no_length"
	sourceChanged        = "changed"
	sourceBadAnswer      = "bad_answer"
	sourceInvalid        = "invalid"
)

// sourceFailure is the failure of the source itself. Failures reads the reason out of its text.
type sourceFailure struct {
	reason string
	err    error
}

func (e *sourceFailure) Error() string { return sourceFailedText + e.reason + ": " + e.err.Error() }
func (e *sourceFailure) Unwrap() error { return e.err }

// silentHosts finds the hosts that keep the connection and say nothing: each link would be waited for.
type silentHosts struct {
	mu       sync.Mutex
	timeouts map[string]int // one after another
}

func (h *silentHosts) skip(host string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.timeouts[host] >= sourceReaders
}

func (h *silentHosts) answered(host string, yes bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if yes {
		delete(h.timeouts, host)
	} else {
		h.timeouts[host]++
	}
}

func sourceHost(source UploadSource) string {
	parsed, err := url.Parse(strings.TrimSpace(source.URL))
	if err != nil {
		return ""
	}
	return parsed.Host
}

func asSourceFailure(err error) *sourceFailure {
	if failure, ok := errors.AsType[*sourceFailure](err); ok {
		return failure
	}
	reason := sourceInvalid
	switch {
	case errors.Is(err, os.ErrNotExist):
		reason = sourceNotFound
	case errors.Is(err, os.ErrPermission):
		reason = sourceRefused
	}
	return &sourceFailure{reason, err}
}

func sourceStatusError(prefix string, response *http.Response) error {
	reason := sourceBadAnswer
	switch response.StatusCode {
	case http.StatusNotFound, http.StatusGone:
		reason = sourceNotFound
	case http.StatusUnauthorized, http.StatusForbidden:
		reason = sourceRefused
	}
	// Not response.Status: the server writes that text, and PostgreSQL refuses NUL in a stored reason.
	text := strings.TrimSpace(strconv.Itoa(response.StatusCode) + " " + http.StatusText(response.StatusCode))
	return &sourceFailure{reason, fmt.Errorf("%s: %s", prefix, text)}
}

// importSourceName names a source where its arguments are not encrypted: a URL can hold a token.
func importSourceName(source UploadSource) string {
	if source.DestinationPath != "" {
		return withoutNUL(source.DestinationPath)
	}
	if source.Type == "local" {
		return withoutNUL(filepath.Base(source.Path))
	}
	parsed, err := url.Parse(strings.TrimSpace(source.URL))
	if err != nil {
		return ""
	}
	if name := path.Base(parsed.Path); path.Ext(name) != "" {
		return withoutNUL(name)
	}
	return withoutNUL(parsed.Hostname())
}

// withoutNUL keeps a name writable: PostgreSQL refuses NUL in JSON, and the whole import with it.
func withoutNUL(name string) string { return strings.ReplaceAll(name, "\x00", "") }

// expandAll reads all sources. One that fails does not stop the others, unless it is the only one.
func (w *UploadBatchWorker) expandAll(ctx context.Context, args UploadBatchArgs, filter uploadFilter) ([][]UploadFileSource, []*sourceFailure, error) {
	expanded := make([][]UploadFileSource, len(args.Sources))
	failures := make([]*sourceFailure, len(args.Sources))
	var group errgroup.Group
	group.SetLimit(sourceReaders)
	// What is not read by then gets an import of its own. The job itself may run for one hour.
	reading, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	silent := silentHosts{timeouts: make(map[string]int)}
	for ordinal, source := range args.Sources {
		group.Go(func() error {
			if source.Type == "http" && reading.Err() != nil {
				failures[ordinal] = &sourceFailure{sourceNotAsked, errors.New("not asked: the time for reading the sources was used up")}
				return nil
			}
			host := sourceHost(source)
			if silent.skip(host) {
				failures[ordinal] = &sourceFailure{sourceUnreachable, errors.New("not read: the server did not answer for the links before this one")}
				return nil
			}
			files, err := w.expand(reading, source, args.Headers, filter)
			silent.answered(host, !errors.Is(err, errSourceTimeout))
			for _, file := range files {
				if !storableImportPath(file.DestinationPath) {
					err = errInvalidUploadSource
				}
			}
			if err != nil {
				failures[ordinal] = asSourceFailure(err)
				return nil
			}
			expanded[ordinal] = files
			return nil
		})
	}
	_ = group.Wait()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if len(failures) == 1 && failures[0] != nil {
		return nil, nil, failures[0]
	}
	return expanded, failures, nil
}

// storableImportPath tells whether PostgreSQL takes the folders of a file: one that it refuses ends the import of all sources.
func storableImportPath(value string) bool {
	folder, name := path.Split(value)
	if name == "" || name == "." || strings.ContainsRune(value, 0) || !utf8.ValidString(folder) {
		return false
	}
	// As the folder is created: a blank name at its end is left out.
	for part := range strings.SplitSeq(path.Clean(strings.TrimSpace(strings.TrimSuffix(folder, "/"))), "/") {
		if strings.Trim(part, " ") == "" || utf8.RuneCountInString(part) > 255 {
			return false
		}
	}
	return true
}

func (w *UploadBatchWorker) expand(ctx context.Context, source UploadSource, defaults map[string]string, batchFilter uploadFilter) ([]UploadFileSource, error) {
	switch source.Type {
	case "local":
		if err := validateLocalImportSource(source.Path, w.localImportRoots); err != nil {
			return nil, err
		}
		return expandLocalSource(source, batchFilter)
	case "http":
		file, err := inspectHTTPSource(ctx, w.httpClient, source, defaults)
		if err != nil {
			return nil, err
		}
		if batchFilter.skipReason(file.DestinationPath, file.Size) != "" {
			return nil, nil
		}
		return []UploadFileSource{file}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported source type %q", errInvalidUploadSource, source.Type)
	}
}

type UploadSourceWorker struct {
	river.WorkerDefaults[UploadSourceArgs]
	pool               *pgxpool.Pool
	queries            *sqlcgen.Queries
	catalog            *catalog.Service
	uploads            *uploads.Service
	pipeline           *transfer.Pipeline
	httpClient         *http.Client
	activeKeyVersion   int32
	encryptionRequired bool
	localImportRoots   []string
	commit             func(context.Context, pgx.Tx) error
	create             func(context.Context, uploads.CreateInput) (*sqlcgen.UploadSession, error)
}

func NewUploadSourceWorker(pool *pgxpool.Pool, catalogService *catalog.Service, uploadService *uploads.Service, pipeline *transfer.Pipeline, httpClient *http.Client, activeKeyVersion int32, encryptionRequired bool, localImportRoots []string) *UploadSourceWorker {
	if httpClient == nil {
		httpClient = NewUploadHTTPClient()
	}
	return &UploadSourceWorker{pool: pool, queries: sqlcgen.New(pool), catalog: catalogService, uploads: uploadService, pipeline: pipeline, httpClient: httpClient, activeKeyVersion: activeKeyVersion, encryptionRequired: encryptionRequired, localImportRoots: append([]string(nil), localImportRoots...), commit: func(ctx context.Context, tx pgx.Tx) error { return tx.Commit(ctx) }}
}

func (w *UploadSourceWorker) Timeout(*river.Job[UploadSourceArgs]) time.Duration {
	return 24 * time.Hour
}

func (w *UploadSourceWorker) Work(ctx context.Context, job *river.Job[UploadSourceArgs]) (workErr error) {
	if w == nil || w.pool == nil || w.catalog == nil || w.uploads == nil || w.pipeline == nil || job == nil || job.JobRow == nil || job.ID <= 0 || job.Args.UserID <= 0 {
		return ErrRuntimeNotConfigured
	}
	defer func() {
		if errors.Is(workErr, uploads.ErrParentUnavailable) || errors.Is(workErr, catalog.ErrParentUnavailable) {
			workErr = river.JobCancel(workErr)
		}
	}()
	batchID, err := uuid.Parse(job.Args.BatchID)
	if err != nil || batchID == uuid.Nil || job.Args.SourceIndex < 0 || job.Args.SourceIndex > math.MaxInt32 {
		return errInvalidUploadSource
	}
	attempt, err := w.uploads.GetImportAttempt(ctx, job.Args.UserID, batchID, int32(job.Args.SourceIndex), job.ID)
	if err != nil {
		return err
	}
	if attempt.TerminalFailureCode.Valid {
		return river.JobCancel(uploads.ErrParentUnavailable)
	}
	parentValue, hasParent := dbtypes.GoogleUUID(attempt.ParentID)
	var parentID *uuid.UUID
	if hasParent {
		parentID = &parentValue
	}
	requestParent, err := parseOptionalUUID(job.Args.ParentID)
	if err != nil {
		return err
	}
	if dbtypes.OptionalUUID(requestParent) != attempt.ParentID {
		return lifecycle.ErrRequestMismatch
	}
	if attempt.ResultFileID.Valid {
		id := uuid.UUID(attempt.ResultFileID.Bytes)
		result, getErr := w.catalog.Get(ctx, job.Args.UserID, id)
		if getErr != nil {
			return getErr
		}
		if (job.Args.Encryption || w.encryptionRequired) && !result.Encryption {
			return uploads.ErrInvalidState
		}
		var key *int32
		if result.EncryptionKeyVersion.Valid {
			value := result.EncryptionKeyVersion.Int32
			key = &value
		}
		_, err = w.catalog.CheckActiveImportResult(ctx, catalog.CheckActiveImportResultInput{UserID: job.Args.UserID, FileID: id, ParentID: parentID, Encryption: result.Encryption, EncryptionKeyVersion: key})
		return err
	}
	var selected *sqlcgen.UploadSession
	var frozen uploads.CreateInput
	if attempt.UploadID.Valid {
		frozen, err = uploads.SelectedImportCreateInput(attempt)
		if err != nil {
			return err
		}
		if (job.Args.Encryption || w.encryptionRequired) && !frozen.Encryption {
			return uploads.ErrInvalidState
		}
		selected, err = w.uploads.Get(ctx, job.Args.UserID, uuid.UUID(attempt.UploadID.Bytes))
		if err != nil {
			if errors.Is(err, uploads.ErrParentUnavailable) {
				return river.JobCancel(err)
			}
			if attempt.SessionMaterialized || !errors.Is(err, uploads.ErrNotFound) {
				return err
			}
		}
		if selected != nil && selected.State == sqlcgen.UploadStateCompleted {
			if !selected.FileID.Valid {
				return uploads.ErrNotFound
			}
			var key *int32
			if selected.EncryptionKeyVersion.Valid {
				value := selected.EncryptionKeyVersion.Int32
				key = &value
			}
			_, err = w.catalog.CheckActiveImportResult(ctx, catalog.CheckActiveImportResultInput{UserID: job.Args.UserID, FileID: uuid.UUID(selected.FileID.Bytes), ParentID: parentID, Encryption: selected.Encryption, EncryptionKeyVersion: key})
			return err
		}
		if selected != nil && (job.Args.Encryption || w.encryptionRequired) && !selected.Encryption {
			return uploads.ErrInvalidState
		}
		if frozen.Encryption {
			if frozen.EncryptionKeyVersion == nil {
				return transfer.ErrEncryptionKey
			}
			if err = w.pipeline.ValidateUploadKey(ctx, job.Args.UserID, *frozen.EncryptionKeyVersion); err != nil {
				return err
			}
		}
	}
	if job.Args.PartConcurrency <= 0 {
		job.Args.PartConcurrency = 4
	}
	job.Args.Encryption = job.Args.Encryption || w.encryptionRequired
	if job.Args.PartConcurrency > 16 {
		return fmt.Errorf("%w: part concurrency exceeds 16", errInvalidUploadSource)
	}
	var chunkSize int64
	if !attempt.UploadID.Valid {
		chunkSize, err = normalizeUploadChunkSize(job.Args.ChunkSize)
		if err != nil {
			return err
		}
	}
	client, _ := river.ClientFromContextSafely[pgx.Tx](ctx)
	_, name := path.Split(job.Args.Source.DestinationPath)
	if name == "" || name == "." {
		return errInvalidUploadSource
	}
	if !attempt.UploadID.Valid {
		probe := job.Args.Source
		if parsed, _, e := mime.ParseMediaType(probe.MIMEType); e == nil {
			probe.MIMEType = parsed
		}
		if err = w.refuseUnknownDestination(ctx, job.Args.UserID, parentID, name, probe, job.Args.Encryption); err != nil {
			return err
		}
	}
	hadModTime, inspected := job.Args.Source.HasModTime, job.Args.Source.Validator
	sourceReader, err := w.openSource(ctx, &job.Args.Source)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := sourceReader.Close(); closeErr != nil {
			workErr = errors.Join(workErr, fmt.Errorf("close upload source: %w", closeErr))
		}
	}()
	if parsed, _, parseErr := mime.ParseMediaType(job.Args.Source.MIMEType); parseErr == nil {
		job.Args.Source.MIMEType = parsed
	}
	buffered := bufio.NewReader(sourceReader)
	if job.Args.Source.MIMEType == "" || job.Args.Source.MIMEType == "application/octet-stream" {
		prefix, peekErr := buffered.Peek(512)
		if peekErr != nil && !errors.Is(peekErr, io.EOF) {
			return fmt.Errorf("read upload source prefix failed: %w", peekErr)
		}
		job.Args.Source.MIMEType = http.DetectContentType(prefix)
		if parsed, _, parseErr := mime.ParseMediaType(job.Args.Source.MIMEType); parseErr == nil {
			job.Args.Source.MIMEType = parsed
		}
		if job.Args.Source.MIMEType == "application/octet-stream" {
			if inferred := mime.TypeByExtension(path.Ext(job.Args.Source.DestinationPath)); inferred != "" {
				if parsed, _, parseErr := mime.ParseMediaType(inferred); parseErr == nil {
					job.Args.Source.MIMEType = parsed
				}
			}
		}
	}
	var session *sqlcgen.UploadSession
	if attempt.UploadID.Valid {
		session = selected
	} else {
		if err = w.refuseUnknownDestination(ctx, job.Args.UserID, parentID, name, job.Args.Source, job.Args.Encryption); err != nil {
			return err
		}
		existing, resolveErr := w.queries.ResolveActiveChild(ctx, sqlcgen.ResolveActiveChildParams{UserID: job.Args.UserID, ParentID: attempt.ParentID, Name: name})
		if resolveErr != nil && !errors.Is(resolveErr, pgx.ErrNoRows) {
			return resolveErr
		}
		var matching *sqlcgen.File
		if resolveErr == nil {
			if existing.Kind != sqlcgen.FileKindFile {
				return uploads.ErrNameConflict
			}
			if job.Args.Source.Type == "local" && (!job.Args.Encryption || existing.Encryption) && existing.Size.Valid && existing.Size.Int64 == job.Args.Source.Size && existing.HashAlgorithm.String == "blake3" && existing.HashValue.Valid && w.localSourceMatches(ctx, job.Args.Source, existing.HashValue.String) {
				matching = existing
			}
		}
		input := uploads.CreateInput{UserID: job.Args.UserID, ParentID: parentID, Name: name, ExpectedSize: job.Args.Source.Size, MIMEType: optionalString(job.Args.Source.MIMEType), ModTime: job.Args.Source.ModTime, ConflictPolicy: sqlcgen.NameConflictPolicyReplace, Encryption: job.Args.Encryption, PartSize: chunkSize}
		if matching == nil {
			input.ID = uuid.New()
			if input.Encryption {
				if w.activeKeyVersion <= 0 {
					return transfer.ErrEncryptionKey
				}
				input.EncryptionKeyVersion = &w.activeKeyVersion
			}
		}
		attempt, err = w.selectImportAttempt(ctx, job, batchID, input, matching)
		if err != nil {
			return err
		}
		if attempt.UploadID.Valid {
			frozen, err = uploads.SelectedImportCreateInput(attempt)
			if err != nil {
				return err
			}
		}
		if attempt.ResultFileID.Valid {
			output := UploadSourceOutput{Path: job.Args.Source.DestinationPath, SourceType: job.Args.Source.Type, Stage: "skipped", Reason: "destination_matches", Progress: 100, TotalBytes: job.Args.Source.Size, UpdatedAt: time.Now().UTC(), FileID: uuid.UUID(attempt.ResultFileID.Bytes).String()}
			if client != nil {
				return river.RecordOutput(ctx, output)
			}
			return nil
		}
	}
	if !attempt.UploadID.Valid {
		return uploads.ErrInvalidState
	}
	if name != frozen.Name || job.Args.Source.Size != frozen.ExpectedSize || (frozen.MIMEType == nil && job.Args.Source.MIMEType != "") || (frozen.MIMEType != nil && job.Args.Source.MIMEType != *frozen.MIMEType) || ((hadModTime || job.Args.Source.HasModTime) && !job.Args.Source.ModTime.UTC().Truncate(time.Microsecond).Equal(frozen.ModTime)) {
		return fmt.Errorf("%w: source metadata differs from selected upload", errInvalidUploadSource)
	}
	if session == nil {
		input := frozen
		if w.create != nil {
			session, err = w.create(ctx, input)
		} else {
			session, err = w.uploads.Create(ctx, input)
		}
	}
	if err != nil {
		return err
	}
	if session.State != sqlcgen.UploadStateOpen {
		return uploads.ErrInvalidState
	}
	uploadID, ok := dbtypes.GoogleUUID(session.ID)
	if !ok {
		return errInvalidUploadSource
	}
	partCount := int(session.ExpectedSize / session.PartSize)
	if session.ExpectedSize%session.PartSize != 0 {
		partCount++
	}
	var jobID int64
	if job.JobRow != nil {
		jobID = job.ID
	}
	localFile, _ := sourceReader.(*os.File)
	concurrency := 1
	if localFile != nil {
		concurrency = job.Args.PartConcurrency
	}
	tracker := newUploadProgressTracker(client, jobID, uploadID, job.Args.Source, session.PartSize, concurrency, partCount, nil)
	if err := tracker.update(ctx, "uploading", false); err != nil {
		return err
	}
	parts, err := w.queries.ListUploadPartsByUploadIDs(ctx, []pgtype.UUID{session.ID})
	if err != nil {
		return fmt.Errorf("list stored upload parts: %w", err)
	}
	skip, err := partsToSkip(parts, partCount, w.pipeline.Hashes(session), job.Args.Source, inspected)
	if err != nil {
		_ = tracker.finish(ctx, "failed", nil)
		return err
	}
	partSource := func(int64, int64) io.Reader { return buffered }
	if localFile != nil {
		partSource = fileParts(localFile)
	}
	if err := sendSourceParts(ctx, session.ExpectedSize, session.PartSize, concurrency, tracker, partSource, skipParts(skip, func(ctx context.Context, partNo int32, size int64, body io.Reader) error {
		_, err := w.pipeline.UploadPart(ctx, transfer.UploadPartRequest{UserID: job.Args.UserID, UploadID: uploadID, PartNo: partNo, PlainSize: size, Body: body})
		return err
	})); err != nil {
		_ = tracker.finish(ctx, "failed", nil)
		return err
	}
	if localFile == nil {
		if _, err := buffered.ReadByte(); !errors.Is(err, io.EOF) {
			_ = tracker.finish(ctx, "failed", nil)
			return errors.New("upload source did not end at declared size")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if job.Args.Source.Type == "local" {
		current, openErr := w.openLocalSource(job.Args.Source.Location)
		if openErr != nil {
			_ = tracker.finish(ctx, "failed", nil)
			return fmt.Errorf("%w: local source changed during upload", errInvalidUploadSource)
		}
		info, statErr := current.Stat()
		_ = current.Close()
		opened, openedErr := localFile.Stat()
		if statErr != nil || openedErr != nil || !os.SameFile(opened, info) || info.Size() != job.Args.Source.Size || !dbtypes.Date(info.ModTime()).Equal(job.Args.Source.ModTime) {
			_ = tracker.finish(ctx, "failed", nil)
			return fmt.Errorf("%w: local source changed during upload", errInvalidUploadSource)
		}
	}
	if err := tracker.update(ctx, "completing", false); err != nil {
		return err
	}
	file, err := w.uploads.Complete(ctx, uploads.CompleteInput{UserID: job.Args.UserID, UploadID: uploadID, Size: session.ExpectedSize})
	if err != nil {
		_ = tracker.finish(ctx, "failed", nil)
		return err
	}
	fileID, _ := dbtypes.GoogleUUID(file.ID)
	return tracker.finish(ctx, "completed", &fileID)
}

// partsToSkip returns the stored parts without a checksum. The server refuses to take them
// again because it cannot compare them, so a retry reads past them. It refuses the retry
// when the file could then hold two versions of the source, or parts that cannot be completed
// together. inspected is the validator that the HTTP source had when the import was queued.
func partsToSkip(parts []*sqlcgen.UploadPart, partCount int, hashing bool, source UploadFileSource, inspected string) (map[int32]bool, error) {
	skip := make(map[int32]bool)
	stored := 0
	for _, part := range parts {
		if part.State != sqlcgen.UploadPartStateStored {
			continue
		}
		stored++
		if !part.Checksum.Valid {
			skip[part.PartNo] = true
		}
	}
	if stored < partCount && (hashing && len(skip) > 0 || !hashing && len(skip) < stored) {
		return nil, river.JobCancel(fmt.Errorf("%w: uploads.hashing-enabled was changed since the first part was sent; start a new import", errInvalidUploadSource))
	}
	if source.Type != "http" || hashing && len(skip) == 0 {
		return skip, nil
	}
	// As with If-Range, a weak ETag does not prove equal bytes.
	proven := inspected != "" && !strings.HasPrefix(inspected, "W/")
	// When all parts are stored, one attempt sent them, because a stream is sent in order.
	if !proven && len(skip) > 0 && stored < partCount {
		return nil, river.JobCancel(fmt.Errorf("%w: nothing proves that the HTTP source is unchanged since the interruption (no ETag and no Last-Modified, or a weak ETag) while uploads.hashing-enabled is off; start a new import", errInvalidUploadSource))
	}
	if proven && inspected != source.Validator { // another mirror may have answered, so River tries again
		return nil, fmt.Errorf("%w: HTTP source changed since the import was queued; start a new import", errInvalidUploadSource)
	}
	return skip, nil
}

func fileParts(file io.ReaderAt) func(offset, size int64) io.Reader {
	return func(offset, size int64) io.Reader { return io.NewSectionReader(file, offset, size) }
}

type sendPart func(ctx context.Context, partNo int32, size int64, body io.Reader) error

// skipParts reads the parts in skip without sending them: a stream has to pass them.
func skipParts(skip map[int32]bool, send sendPart) sendPart {
	return func(ctx context.Context, partNo int32, size int64, body io.Reader) error {
		if skip[partNo] {
			_, err := io.Copy(io.Discard, body)
			return err
		}
		return send(ctx, partNo, size, body)
	}
}

// sendSourceParts sends up to concurrency parts at once. A source that can be read
// only once needs a concurrency of 1: its parts are then read and sent in order.
func sendSourceParts(ctx context.Context, size, partSize int64, concurrency int, tracker *uploadProgressTracker, source func(offset, size int64) io.Reader, send sendPart) error {
	reportCtx, stopReport := context.WithCancel(ctx)
	var report sync.WaitGroup
	defer report.Wait()
	defer stopReport()
	report.Go(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-reportCtx.Done():
				return
			case <-ticker.C:
				_ = tracker.update(reportCtx, "uploading", false)
			}
		}
	})
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(concurrency)
	for offset := int64(0); offset < size && groupCtx.Err() == nil; offset += partSize {
		group.Go(func() error {
			if err := groupCtx.Err(); err != nil {
				return err
			}
			length := min(partSize, size-offset)
			// Limit each part so the pipeline EOF probe cannot consume the next part.
			body := &io.LimitedReader{R: source(offset, length), N: length}
			if err := send(groupCtx, int32(offset/partSize)+1, length, io.TeeReader(body, tracker)); err != nil {
				return err
			}
			if body.N != 0 {
				return io.ErrUnexpectedEOF
			}
			tracker.partCompleted(groupCtx, length)
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

// Selection commits before materialization; uncertain acknowledgements never select another UUID.
func (w *UploadSourceWorker) selectImportAttempt(ctx context.Context, job *river.Job[UploadSourceArgs], batchID uuid.UUID, input uploads.CreateInput, matching *sqlcgen.File) (attempt *sqlcgen.ImportJobAttempt, workErr error) {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer rollbackJobTransaction(tx, &workErr)
	if err = lifecycle.LockOwnerTx(ctx, tx, job.Args.UserID); err != nil {
		return nil, err
	}
	if matching != nil {
		var key *int32
		if matching.EncryptionKeyVersion.Valid {
			value := matching.EncryptionKeyVersion.Int32
			key = &value
		}
		if _, err = w.catalog.CheckActiveImportResultTx(ctx, tx, catalog.CheckActiveImportResultInput{UserID: job.Args.UserID, FileID: uuid.UUID(matching.ID.Bytes), ParentID: input.ParentID, Encryption: matching.Encryption, EncryptionKeyVersion: key}); err != nil {
			return nil, err
		}
		attempt, err = w.uploads.RecordImportResultTx(ctx, tx, uploads.RecordImportResultInput{UserID: job.Args.UserID, BatchID: batchID, SourceIndex: int32(job.Args.SourceIndex), JobID: job.ID, ResultFileID: uuid.UUID(matching.ID.Bytes), Encryption: matching.Encryption, EncryptionKeyVersion: key})
	} else {
		attempt, err = w.uploads.ReserveImportAttemptTx(ctx, tx, uploads.ReserveImportAttemptInput{UserID: job.Args.UserID, BatchID: batchID, SourceIndex: int32(job.Args.SourceIndex), JobID: job.ID, UploadID: input.ID, Create: input})
	}
	if err != nil {
		return nil, err
	}
	if err = w.commit(ctx, tx); err == nil {
		return attempt, nil
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return nil, fmt.Errorf("commit import selection: %w", err)
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	retained, readErr := w.uploads.GetImportAttempt(readCtx, job.Args.UserID, batchID, int32(job.Args.SourceIndex), job.ID)
	if readErr != nil {
		return nil, errors.Join(fmt.Errorf("commit import selection: %w", err), readErr)
	}
	if retained.TerminalFailureCode.Valid {
		return nil, errors.Join(err, river.JobCancel(uploads.ErrParentUnavailable))
	}
	if retained.UploadID == attempt.UploadID && retained.ResultFileID == attempt.ResultFileID {
		return retained, nil
	}
	return nil, fmt.Errorf("commit import selection: %w", err)
}

type UploadSourceOutput struct {
	UploadID            string    `json:"uploadId,omitempty"`
	FileID              string    `json:"fileId,omitempty"`
	Path                string    `json:"path"`
	SourceType          string    `json:"sourceType"`
	Stage               string    `json:"stage"`
	Reason              string    `json:"reason,omitempty"`
	Progress            float64   `json:"progress"`
	UploadedBytes       int64     `json:"uploadedBytes"`
	StoredBytes         int64     `json:"storedBytes"`
	TotalBytes          int64     `json:"totalBytes"`
	SpeedBytesPerSecond int64     `json:"speedBytesPerSecond"`
	CompletedParts      int32     `json:"completedParts"`
	TotalParts          int       `json:"totalParts"`
	ChunkSize           int64     `json:"chunkSize"`
	PartConcurrency     int       `json:"partConcurrency"`
	StartedAt           time.Time `json:"startedAt"`
	UpdatedAt           time.Time `json:"updatedAt"`
}

type uploadProgressTracker struct {
	client      *river.Client[pgx.Tx]
	jobID       int64
	output      UploadSourceOutput
	started     time.Time
	transferred atomic.Int64
	attempted   atomic.Int64
	stored      atomic.Int64
	completed   atomic.Int32
	mu          sync.Mutex
}

func newUploadProgressTracker(client *river.Client[pgx.Tx], jobID int64, uploadID uuid.UUID, source UploadFileSource, chunkSize int64, concurrency, totalParts int, stored map[int32]int64) *uploadProgressTracker {
	now := time.Now().UTC()
	tracker := &uploadProgressTracker{client: client, jobID: jobID, started: now, output: UploadSourceOutput{UploadID: uploadID.String(), Path: source.DestinationPath, SourceType: source.Type, TotalBytes: source.Size, TotalParts: totalParts, ChunkSize: chunkSize, PartConcurrency: concurrency, StartedAt: now}}
	for _, size := range stored {
		tracker.stored.Add(size)
		tracker.completed.Add(1)
	}
	return tracker
}

func (t *uploadProgressTracker) Write(p []byte) (int, error) {
	t.transferred.Add(int64(len(p)))
	t.attempted.Add(int64(len(p)))
	return len(p), nil
}

func (t *uploadProgressTracker) partCompleted(ctx context.Context, size int64) {
	t.mu.Lock() // a report between the two would miss the part
	t.transferred.Add(-size)
	t.stored.Add(size)
	t.completed.Add(1)
	t.mu.Unlock()
	_ = t.update(ctx, "uploading", false)
}

func (t *uploadProgressTracker) update(ctx context.Context, stage string, terminal bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now().UTC()
	stored, transferred := t.stored.Load(), t.transferred.Load()
	uploaded := min(t.output.TotalBytes, stored+transferred)
	t.output.Stage, t.output.StoredBytes, t.output.UploadedBytes = stage, stored, uploaded
	t.output.CompletedParts, t.output.UpdatedAt = t.completed.Load(), now
	if t.output.TotalBytes == 0 || stage == "completed" || stage == "skipped" {
		t.output.Progress = 100
	} else {
		t.output.Progress = float64(uploaded) * 100 / float64(t.output.TotalBytes)
	}
	if elapsed := now.Sub(t.started).Seconds(); elapsed > 0 {
		t.output.SpeedBytesPerSecond = int64(float64(t.attempted.Load()) / elapsed)
	}
	if terminal {
		if t.client == nil {
			return nil
		}
		return river.RecordOutput(ctx, t.output)
	}
	if t.client == nil || t.jobID <= 0 {
		return nil
	}
	_, err := t.client.JobUpdate(ctx, t.jobID, &river.JobUpdateParams{Output: t.output})
	return err
}

func normalizeUploadChunkSize(value int64) (int64, error) {
	if value <= 0 {
		return defaultUploadChunk, nil
	}
	if value < minUploadChunk || value > maxUploadChunk {
		return 0, fmt.Errorf("%w: chunk size must be between 64 MiB and 2000 MiB", errInvalidUploadSource)
	}
	aligned := ((value + uploadChunkBlock/2) / uploadChunkBlock) * uploadChunkBlock
	return min(aligned, maxUploadChunk), nil
}

// refuseUnknownDestination stops an import when an upload of the same file lost its destination.
// Other open uploads are left to the clients that made them.
func (w *UploadSourceWorker) refuseUnknownDestination(ctx context.Context, userID int64, parentID *uuid.UUID, name string, source UploadFileSource, encryption bool) error {
	modTime := pgtype.Timestamptz{}
	if source.HasModTime {
		modTime = dbtypes.Time(source.ModTime)
	}
	sessions, err := w.queries.FindResumableUploadSessions(ctx, sqlcgen.FindResumableUploadSessionsParams{
		UserID: userID, ParentID: dbtypes.OptionalUUID(parentID), Name: name,
		ExpectedSize: source.Size, Encryption: encryption, MimeType: dbtypes.OptionalText(optionalString(source.MIMEType)),
		HasModTime: source.HasModTime, ModTime: modTime,
	})
	if err != nil {
		return fmt.Errorf("find uploads without a destination: %w", err)
	}
	if slices.ContainsFunc(sessions, func(session *sqlcgen.UploadSession) bool {
		return session.TerminalFailureCode.String == "upload_destination_unknown"
	}) {
		return uploads.ErrParentUnavailable
	}
	return nil
}

func (t *uploadProgressTracker) finish(ctx context.Context, stage string, fileID *uuid.UUID) error {
	if fileID != nil {
		t.output.FileID = fileID.String()
	}
	if stage == "completed" {
		t.stored.Store(t.output.TotalBytes)
		t.transferred.Store(0)
		t.completed.Store(int32(t.output.TotalParts))
	}
	return t.update(ctx, stage, true)
}

func (w *UploadSourceWorker) openSource(ctx context.Context, source *UploadFileSource) (io.ReadCloser, error) {
	if source.Type == "local" {
		file, err := w.openLocalSource(source.Location)
		if err != nil {
			return nil, &sourceFailure{sourceNotFound, errors.New("open local upload source failed")}
		}
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() {
			_ = file.Close()
			return nil, errInvalidUploadSource
		}
		if info.Size() != source.Size {
			_ = file.Close()
			return nil, &sourceFailure{sourceChanged, errSourceSizeChanged}
		}
		source.ModTime, source.HasModTime = dbtypes.Date(info.ModTime()), true
		return file, nil
	}
	if source.Type != "http" {
		return nil, errInvalidUploadSource
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.Location, nil)
	if err != nil {
		return nil, errInvalidUploadSource
	}
	if request.URL.Scheme != "http" && request.URL.Scheme != "https" {
		return nil, errInvalidUploadSource
	}
	prepareSourceRequest(request, source.Headers)
	response, err := w.httpClient.Do(request)
	if err != nil {
		return nil, sourceRequestError("open", err)
	}
	encoding := strings.TrimSpace(response.Header.Get("Content-Encoding"))
	if response.StatusCode != http.StatusOK || response.ContentLength < 0 || response.Header.Get("Content-Range") != "" || response.Uncompressed || (encoding != "" && !strings.EqualFold(encoding, "identity")) {
		_ = response.Body.Close()
		if response.StatusCode >= http.StatusBadRequest {
			return nil, sourceStatusError("open HTTP upload source", response)
		}
		return nil, &sourceFailure{sourceBadAnswer, errors.New("HTTP upload source requires a full identity response with content length")}
	}
	if response.ContentLength != source.Size {
		_ = response.Body.Close()
		return nil, &sourceFailure{sourceChanged, errSourceSizeChanged}
	}
	source.MIMEType = strings.TrimSpace(strings.Split(response.Header.Get("Content-Type"), ";")[0])
	source.ModTime, err = http.ParseTime(response.Header.Get("Last-Modified"))
	source.HasModTime = err == nil
	source.Validator = httpValidator(response.Header)
	return response.Body, nil
}

func (w *UploadSourceWorker) localSourceMatches(ctx context.Context, source UploadFileSource, expected string) bool {
	file, err := w.openLocalSource(source.Location)
	if err != nil {
		return false
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return false
	}
	hasher := treehash.NewBlockHasher()
	buffer := make([]byte, 64*1024)
	var size int64
	for {
		if ctx.Err() != nil {
			return false
		}
		n, readErr := file.Read(buffer)
		_, _ = hasher.Write(buffer[:n])
		size += int64(n)
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return false
		}
	}
	current, err := w.openLocalSource(source.Location)
	if err != nil {
		return false
	}
	defer current.Close()
	after, err := current.Stat()
	return err == nil && os.SameFile(before, after) && before.Size() == after.Size() && before.ModTime().Equal(after.ModTime()) && size == source.Size && expected == treehash.SumToHex(treehash.ComputeTreeHash(hasher.Sum()))
}

func (w *UploadSourceWorker) openLocalSource(location string) (*os.File, error) {
	location = filepath.Clean(location)
	if !filepath.IsAbs(location) || len(w.localImportRoots) == 0 {
		return nil, errInvalidUploadSource
	}
	resolvedLocation, err := filepath.EvalSymlinks(location)
	if err != nil || resolvedLocation != location {
		return nil, errInvalidUploadSource
	}
	for _, configuredRoot := range w.localImportRoots {
		root := filepath.Clean(strings.TrimSpace(configuredRoot))
		if !filepath.IsAbs(root) {
			continue
		}
		resolvedRoot, err := filepath.EvalSymlinks(root)
		if err != nil {
			continue
		}
		relative, err := filepath.Rel(resolvedRoot, resolvedLocation)
		if err != nil || !filepath.IsLocal(relative) {
			continue
		}
		// Resolution preserves configured aliases; the rooted open enforces containment even if paths change.
		file, err := os.OpenInRoot(resolvedRoot, relative)
		if err == nil {
			return file, nil
		}
	}
	return nil, errInvalidUploadSource
}

type uploadFilter struct {
	exclude []*regexp.Regexp
	minSize *int64
	maxSize *int64
}

func newUploadFilter(patterns []string, minSize, maxSize string) (uploadFilter, error) {
	filter := uploadFilter{}
	for _, pattern := range patterns {
		compiled, err := compileUploadGlob(pattern)
		if err != nil {
			return uploadFilter{}, err
		}
		filter.exclude = append(filter.exclude, compiled)
	}
	for _, item := range []struct {
		value  string
		target **int64
	}{{minSize, &filter.minSize}, {maxSize, &filter.maxSize}} {
		value, target := item.value, item.target
		if strings.TrimSpace(value) == "" {
			continue
		}
		size, err := parseUploadSize(value)
		if err != nil {
			return uploadFilter{}, err
		}
		*target = &size
	}
	if filter.minSize != nil && filter.maxSize != nil && *filter.minSize > *filter.maxSize {
		return uploadFilter{}, fmt.Errorf("%w: minimum size exceeds maximum size", errInvalidUploadSource)
	}
	return filter, nil
}

func (f uploadFilter) skipReason(name string, size int64) string {
	normalized := strings.TrimPrefix(path.Clean(strings.ReplaceAll(name, "\\", "/")), "./")
	for _, pattern := range f.exclude {
		if pattern.MatchString(normalized) {
			return skipExcluded
		}
	}
	if f.minSize != nil && size < *f.minSize {
		return skipBelowMinSize
	}
	if f.maxSize != nil && size > *f.maxSize {
		return skipAboveMaxSize
	}
	return ""
}

func parseUploadSize(value string) (int64, error) {
	normalized := strings.TrimSpace(value)
	match := regexp.MustCompile(`(?i)^([0-9]+(?:\.[0-9]+)?)\s*([kmgtpe]?i?b?)?$`).FindStringSubmatch(normalized)
	if match == nil {
		return 0, fmt.Errorf("%w: invalid size %q", errInvalidUploadSource, value)
	}
	number, err := strconv.ParseFloat(match[1], 64)
	if err != nil || number < 0 {
		return 0, fmt.Errorf("%w: invalid size %q", errInvalidUploadSource, value)
	}
	unit := strings.ToUpper(match[2])
	unit = strings.TrimSuffix(unit, "B")
	base := float64(1000)
	if strings.HasSuffix(unit, "I") {
		base = 1024
		unit = strings.TrimSuffix(unit, "I")
	}
	power := strings.Index(" KMGTPE", unit)
	if power < 0 {
		return 0, fmt.Errorf("%w: invalid size %q", errInvalidUploadSource, value)
	}
	result := number * math.Pow(base, float64(power))
	if result >= math.MaxInt64 || math.Trunc(result) != result {
		return 0, fmt.Errorf("%w: invalid size %q", errInvalidUploadSource, value)
	}
	return int64(result), nil
}

func compileUploadGlob(pattern string) (*regexp.Regexp, error) {
	pattern = strings.TrimPrefix(path.Clean(strings.ReplaceAll(strings.TrimSpace(pattern), "\\", "/")), "./")
	if pattern == "" || pattern == "." {
		return nil, fmt.Errorf("%w: empty exclusion", errInvalidUploadSource)
	}
	var expression strings.Builder
	expression.WriteString("^(?:.*/)?")
	for index := 0; index < len(pattern); index++ {
		switch pattern[index] {
		case '*':
			if index+1 < len(pattern) && pattern[index+1] == '*' {
				if index+2 < len(pattern) && pattern[index+2] == '/' {
					expression.WriteString("(?:.*/)?")
					index += 2
				} else {
					expression.WriteString(".*")
					index++
				}
			} else {
				expression.WriteString("[^/]*")
			}
		case '?':
			expression.WriteString("[^/]")
		default:
			expression.WriteString(regexp.QuoteMeta(string(pattern[index])))
		}
	}
	expression.WriteString("$")
	compiled, err := regexp.Compile(expression.String())
	if err != nil {
		return nil, fmt.Errorf("%w: exclusion %q: %v", errInvalidUploadSource, pattern, err)
	}
	return compiled, nil
}

// redactPathError keeps the syscall cause while hiding the local path.
func redactPathError(err error) error {
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		return err
	}
	redacted := *pathErr
	redacted.Path = "<redacted>"
	return &redacted
}

func validateLocalImportSource(location string, roots []string) error {
	location = filepath.Clean(strings.TrimSpace(location))
	if !filepath.IsAbs(location) {
		return fmt.Errorf("%w: local path must be absolute", errInvalidUploadSource)
	}
	if len(roots) == 0 {
		return &sourceFailure{sourceRefused, fmt.Errorf("%w: local imports are disabled", errInvalidUploadSource)}
	}
	resolvedLocation, err := filepath.EvalSymlinks(location)
	if err != nil {
		return fmt.Errorf("inspect local upload source: %w", redactPathError(err))
	}
	for _, configuredRoot := range roots {
		root := filepath.Clean(strings.TrimSpace(configuredRoot))
		if !filepath.IsAbs(root) {
			continue
		}
		resolvedRoot, err := filepath.EvalSymlinks(root)
		if err != nil {
			continue
		}
		relative, err := filepath.Rel(resolvedRoot, resolvedLocation)
		if err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			return nil
		}
	}
	return &sourceFailure{sourceRefused, fmt.Errorf("%w: local path is outside configured import roots", errInvalidUploadSource)}
}

func expandLocalSource(source UploadSource, batchFilter uploadFilter) ([]UploadFileSource, error) {
	location := filepath.Clean(strings.TrimSpace(source.Path))
	if !filepath.IsAbs(location) {
		return nil, fmt.Errorf("%w: local path must be absolute", errInvalidUploadSource)
	}
	info, err := os.Lstat(location)
	if err != nil {
		return nil, fmt.Errorf("inspect local upload source: %w", redactPathError(err))
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: symlink sources are not supported", errInvalidUploadSource)
	}
	location, err = filepath.EvalSymlinks(location)
	if err != nil {
		return nil, fmt.Errorf("resolve local upload source: %w", redactPathError(err))
	}
	filter, err := newUploadFilter(source.Exclude, "", "")
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: local source is not a regular file", errInvalidUploadSource)
		}
		name := source.DestinationPath
		if name == "" {
			name = info.Name()
		}
		destination, err := validateDestinationPath(name)
		if err != nil {
			return nil, err
		}
		if uploadSkipReason(batchFilter, filter, info.Name(), info.Size()) != "" {
			return nil, nil
		}
		return []UploadFileSource{{Type: "local", Location: location, DestinationPath: destination, Size: info.Size(), ModTime: dbtypes.Date(info.ModTime()), HasModTime: true, MIMEType: mime.TypeByExtension(filepath.Ext(info.Name()))}}, nil
	}
	baseDestination, err := validateDestinationPath(source.DestinationPath)
	if err != nil {
		return nil, err
	}
	files := make([]UploadFileSource, 0)
	err = filepath.WalkDir(location, func(filePath string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return redactPathError(walkErr)
		}
		relative, err := filepath.Rel(location, filePath)
		if err != nil || relative == "." {
			return err
		}
		relative = filepath.ToSlash(relative)
		if entry.Type()&os.ModeSymlink != 0 {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			if filter.skipReason(relative, 0) == skipExcluded || batchFilter.skipReason(relative, 0) == skipExcluded {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return redactPathError(err)
		}
		if !info.Mode().IsRegular() || uploadSkipReason(batchFilter, filter, relative, info.Size()) != "" {
			return nil
		}
		files = append(files, UploadFileSource{Type: "local", Location: filePath, DestinationPath: cleanDestinationPath(path.Join(baseDestination, relative)), Size: info.Size(), ModTime: dbtypes.Date(info.ModTime()), HasModTime: true, MIMEType: mime.TypeByExtension(filepath.Ext(info.Name()))})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk local upload source: %w", redactPathError(err))
	}
	return files, nil
}

func inspectHTTPSource(ctx context.Context, client *http.Client, source UploadSource, defaults map[string]string) (UploadFileSource, error) {
	if client == nil {
		client = http.DefaultClient
	}
	parsed, err := url.Parse(strings.TrimSpace(source.URL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return UploadFileSource{}, fmt.Errorf("%w: invalid HTTP URL", errInvalidUploadSource)
	}
	headers := mergeUploadHeaders(defaults, source.Headers)
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return UploadFileSource{}, err
	}
	prepareSourceRequest(request, headers)
	request.Header.Set("Range", "bytes=0-0")
	response, err := client.Do(request)
	if err != nil {
		return UploadFileSource{}, sourceRequestError("inspect", err)
	}
	_ = response.Body.Close()
	size := response.ContentLength
	switch response.StatusCode {
	case http.StatusOK:
		// The server ignored Range; Content-Length describes the whole file.
	case http.StatusPartialContent:
		total, ok := strings.CutPrefix(response.Header.Get("Content-Range"), "bytes 0-0/")
		size, err = strconv.ParseInt(total, 10, 64)
		if !ok || err != nil || size <= 0 || (response.ContentLength >= 0 && response.ContentLength != 1) {
			return UploadFileSource{}, &sourceFailure{sourceBadAnswer, fmt.Errorf("%w: invalid HTTP source content range", errInvalidUploadSource)}
		}
	case http.StatusRequestedRangeNotSatisfiable:
		// A zero-byte file cannot satisfy bytes=0-0.
		if response.Header.Get("Content-Range") != "bytes */0" {
			return UploadFileSource{}, sourceStatusError("inspect HTTP upload source", response)
		}
		size = 0
	default:
		return UploadFileSource{}, sourceStatusError("inspect HTTP upload source", response)
	}
	if size < 0 {
		return UploadFileSource{}, &sourceFailure{sourceNoLength, fmt.Errorf("%w: HTTP source has no content length", errInvalidUploadSource)}
	}
	name := source.DestinationPath
	if name == "" {
		if _, params, parseErr := mime.ParseMediaType(response.Header.Get("Content-Disposition")); parseErr == nil {
			name = params["filename"]
		}
	}
	if name == "" {
		name = path.Base(parsed.Path)
	}
	if name == "" || name == "." || name == "/" {
		return UploadFileSource{}, fmt.Errorf("%w: HTTP destination name is required", errInvalidUploadSource)
	}
	modTime, timeErr := http.ParseTime(response.Header.Get("Last-Modified"))
	destination, err := validateDestinationPath(name)
	if err != nil {
		return UploadFileSource{}, err
	}
	return UploadFileSource{Type: "http", Location: parsed.String(), Headers: headers, DestinationPath: destination, Size: size, ModTime: modTime.UTC(), HasModTime: timeErr == nil, MIMEType: strings.TrimSpace(strings.Split(response.Header.Get("Content-Type"), ";")[0]), Validator: httpValidator(response.Header)}, nil
}

// httpValidator returns what identifies the representation: the ETag, else the time of its last change.
func httpValidator(header http.Header) string {
	if etag := strings.TrimSpace(header.Get("ETag")); etag != "" {
		return etag
	}
	modTime, err := http.ParseTime(header.Get("Last-Modified"))
	if err != nil {
		return ""
	}
	return modTime.UTC().Format(http.TimeFormat)
}

func mergeUploadHeaders(defaults, overrides map[string]string) map[string]string {
	result := make(map[string]string, len(defaults)+len(overrides))
	for key, value := range defaults {
		result[http.CanonicalHeaderKey(key)] = value
	}
	for key, value := range overrides {
		result[http.CanonicalHeaderKey(key)] = value
	}
	return result
}

func applyUploadHeaders(target http.Header, values map[string]string) {
	for key, value := range values {
		switch http.CanonicalHeaderKey(key) {
		case "Host", "Content-Length", "Range", "Connection", "Transfer-Encoding", "Proxy-Connection":
			continue
		}
		target.Set(key, value)
	}
}

// prepareSourceRequest applies user headers without letting them change which representation is fetched.
func prepareSourceRequest(req *http.Request, headers map[string]string) {
	applyUploadHeaders(req.Header, headers)
	for _, name := range []string{"If-Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		req.Header.Del(name)
	}
	req.Header.Set("Accept-Encoding", "identity")
}

func cleanDestinationPath(value string) string {
	cleaned := path.Clean(strings.TrimSpace(strings.ReplaceAll(value, "\\", "/")))
	if cleaned == "." || cleaned == "/" {
		return ""
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return ""
	}
	return strings.TrimPrefix(cleaned, "/")
}

func validateDestinationPath(value string) (string, error) {
	normalized := strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	if normalized == "" {
		return "", nil
	}
	if strings.HasPrefix(normalized, "/") {
		return "", fmt.Errorf("%w: destination path must be relative", errInvalidUploadSource)
	}
	cleaned := cleanDestinationPath(normalized)
	if cleaned == "" {
		return "", fmt.Errorf("%w: invalid destination path", errInvalidUploadSource)
	}
	return cleaned, nil
}

func parseOptionalUUID(value string) (*uuid.UUID, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid parent id", errInvalidUploadSource)
	}
	return &parsed, nil
}

func optionalString(value string) *string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return &value
}

func uploadSkipReason(batch, source uploadFilter, name string, size int64) string {
	if reason := batch.skipReason(name, size); reason != "" {
		return reason
	}
	return source.skipReason(name, size)
}

// sourceRequestError names the kind of a failed request, without the URL, which can hold a token.
func sourceRequestError(action string, err error) error {
	if failure, ok := errors.AsType[*sourceFailure](err); ok {
		return failure
	}
	if urlErr, ok := errors.AsType[*url.Error](err); ok && errors.Is(err, errInvalidUploadSource) {
		return &sourceFailure{sourcePrivateAddress, urlErr.Err}
	}
	_, unknownHost := errors.AsType[*net.DNSError](err)
	_, badCertificate := errors.AsType[*tls.CertificateVerificationError](err)
	netErr, isNet := errors.AsType[net.Error](err)
	reason, text := sourceUnreachable, action+" HTTP upload source request failed"
	switch {
	case isNet && netErr.Timeout():
		return &sourceFailure{reason, fmt.Errorf("%s: %w", text, errSourceTimeout)}
	case unknownHost:
		text += ": the host name was not found"
	case badCertificate:
		reason, text = sourceCertificate, text+": the certificate of the server is not valid"
	case errors.Is(err, syscall.ECONNREFUSED):
		text += ": the server refused the connection"
	}
	return &sourceFailure{reason, errors.New(text)}
}

func NewUploadHTTPClient() *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		Proxy:                 nil,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		addresses, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
		for _, address := range addresses {
			if !safeUploadAddress(address) {
				continue
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(address.String(), port))
		}
		return nil, fmt.Errorf("%w: HTTP target has no public address", errInvalidUploadSource)
	}
	client := &http.Client{Transport: transport}
	client.CheckRedirect = func(request *http.Request, via []*http.Request) error {
		if request.URL.Scheme != "http" && request.URL.Scheme != "https" {
			return &sourceFailure{sourceBadAnswer, fmt.Errorf("%w: unsupported redirect scheme", errInvalidUploadSource)}
		}
		if len(via) >= 10 {
			return &sourceFailure{sourceBadAnswer, errors.New("stopped after 10 redirects")}
		}
		if len(via) > 0 && uploadRedirectChainLeftOrigin(request, via) {
			request.Header.Del("Referer")
			request.Header.Del("Authorization")
			request.Header.Del("Cookie")
			request.Header.Del("Proxy-Authorization")
			// Redirects copy the initial request's headers; only server-set ones may cross origins.
			for name := range via[0].Header {
				if name != "Range" && name != "Accept-Encoding" {
					request.Header.Del(name)
				}
			}
		}
		return nil
	}
	return client
}

// uploadRedirectChainLeftOrigin reports whether the target or any earlier hop left the original origin.
func uploadRedirectChainLeftOrigin(request *http.Request, via []*http.Request) bool {
	for _, hop := range via[1:] {
		if uploadRedirectLeavesOrigin(via[0].URL, hop.URL) {
			return true
		}
	}
	return uploadRedirectLeavesOrigin(via[0].URL, request.URL)
}

func uploadRedirectLeavesOrigin(from, to *url.URL) bool {
	return !strings.EqualFold(uploadHostPort(from), uploadHostPort(to)) || (from.Scheme == "https" && to.Scheme != "https")
}

func uploadHostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// IANA special-purpose ranges that are not public unicast but pass the netip predicates.
var blockedUploadPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("2001::/32"),
}

func safeUploadAddress(address netip.Addr) bool {
	address = address.Unmap()
	for _, prefix := range blockedUploadPrefixes {
		if prefix.Contains(address) {
			return false
		}
	}
	return address.IsValid() && !address.IsUnspecified() && !address.IsLoopback() && !address.IsPrivate() && !address.IsLinkLocalUnicast() && !address.IsLinkLocalMulticast() && !address.IsMulticast()
}
