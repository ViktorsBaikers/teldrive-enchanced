package uploads

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/testutil/fakedb"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
	"github.com/tgdrive/teldrive/v2/internal/treehash"
)

func openSession(id uuid.UUID) *sqlcgen.UploadSession {
	return &sqlcgen.UploadSession{
		ID: dbtypes.UUID(id), UserID: 1001, Name: "new.bin", PartSize: treehash.BlockSize, State: sqlcgen.UploadStateOpen,
		ConflictPolicy: sqlcgen.NameConflictPolicyFail, ExpiresAt: dbtypes.Time(time.Now().Add(time.Hour)),
	}
}

func TestCompletionThatLosesTheRaceReturnsTheFile(t *testing.T) {
	uploadID, fileID := uuid.New(), uuid.New()
	for name, tc := range map[string]struct {
		after   *sqlcgen.UploadSession // what the session is once the parts are gone
		readErr error
		want    error
	}{
		"ordinary upload, replaced by its receipt": {},
		"guarded upload, kept as completed":        {after: &sqlcgen.UploadSession{State: sqlcgen.UploadStateCompleted, Guarded: true}, want: errPoolReached},
		"still open and really incomplete":         {after: openSession(uploadID), want: ErrIncomplete},
		"database gone":                            {readErr: errors.New("gone"), want: errors.New("gone")},
	} {
		t.Run(name, func(t *testing.T) {
			before := openSession(uploadID)
			before.ExpectedSize = 4
			reads := 0
			db := &fakedb.Tx{Answer: func(name string, _ []any) any {
				switch name {
				case "GetUploadSessionForUser":
					if reads++; reads == 1 {
						return []*sqlcgen.UploadSession{before}
					}
					if tc.readErr != nil {
						return tc.readErr
					}
					if tc.after != nil {
						return []*sqlcgen.UploadSession{tc.after}
					}
				case "GetUploadCompletion":
					return []*sqlcgen.GetUploadCompletionRow{{UploadID: dbtypes.UUID(uploadID), File: sqlcgen.File{ID: dbtypes.UUID(fileID), UserID: 1001}}}
				case "GetFileForUser":
					return []*sqlcgen.File{{ID: dbtypes.UUID(fileID), UserID: 1001, Status: sqlcgen.FileStatusActive, Size: dbtypes.Int8(4)}}
				}
				return nil
			}}
			in := CompleteInput{UserID: 1001, UploadID: uploadID, Size: 4}
			file, err := (&Service{queries: sqlcgen.New(db), pool: closedPool(t), now: time.Now}).Complete(t.Context(), in)
			if tc.want == nil {
				if err != nil || file.ID != dbtypes.UUID(fileID) {
					t.Fatalf("Complete() = %v, %v", file, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want.Error()) {
				t.Fatalf("Complete() error = %v, want %v", err, tc.want)
			}
		})
	}
}

var errPoolReached = errors.New("closed pool")

func closedPool(t *testing.T) *pgxpool.Pool {
	pool := onepool.New(t, nil)
	pool.Close()
	return pool
}

// tracedPool answers like onepool and records every statement.
func tracedPool(t *testing.T, answers map[string]any) (*pgxpool.Pool, *statementLog) {
	log := &statementLog{}
	config := onepool.New(t, answers).Config()
	config.ConnConfig.Tracer = log
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, log
}

type statementLog struct {
	mu  sync.Mutex
	sql []string
}

func (l *statementLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sql = append(l.sql, data.SQL)
	return ctx
}

func (*statementLog) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (l *statementLog) ran(part string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.sql, func(sql string) bool { return strings.Contains(sql, part) })
}

type invalidated []uuid.UUID

func (i *invalidated) InvalidateFiles(_ context.Context, _ int64, ids ...uuid.UUID) {
	*i = append(*i, ids...)
}

func TestReplacingCompletionWithALostCommitAnswer(t *testing.T) {
	uploadID, oldID := uuid.New(), uuid.New()
	session := openSession(uploadID)
	session.ConflictPolicy = sqlcgen.NameConflictPolicyReplace
	one := &struct{ N int64 }{1}
	pool, log := tracedPool(t, map[string]any{
		"GetUploadSessionForUser":                 session,
		"LockUploadSessionForUser":                session,
		"HasPhysicalDeletionFence":                &struct{ Fenced bool }{},
		"ResolveActiveChild":                      &sqlcgen.File{ID: dbtypes.UUID(oldID), UserID: 1001, Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive},
		"ListLifecycleSubtreeIDs":                 &struct{ ID pgtype.UUID }{dbtypes.UUID(oldID)},
		"LockUploadDestinationConflict":           &sqlcgen.File{ID: dbtypes.UUID(oldID), Kind: sqlcgen.FileKindFile},
		"MarkActiveFileDeletionPendingForReplace": one,
		"MarkUploadCompleting":                    session,
		"InsertFileFromUpload":                    &sqlcgen.File{ID: dbtypes.UUID(uuid.New()), UserID: 1001},
		"CompleteUploadSession":                   session,
		"CreateUploadCompletionReceipt":           one,
	})
	service := NewService(pool)
	if err := service.BindLifecycle(lifecycle.NewService(pool, nil)); err != nil {
		t.Fatal(err)
	}
	lost := errors.New("commit answer lost")
	service.commit = func(ctx context.Context, tx pgx.Tx) error { return errors.Join(tx.Commit(ctx), lost) }
	var dropped invalidated
	service.catalogInvalidator = &dropped
	if _, err := service.Complete(t.Context(), CompleteInput{UserID: 1001, UploadID: uploadID}); !errors.Is(err, lost) {
		t.Fatalf("Complete() error = %v", err)
	}
	if !slices.Equal(dropped, invalidated{oldID}) {
		t.Errorf("invalidated files = %v, want the replaced one", dropped)
	}
	if !log.ran("SET LOCAL teldrive.event_bulk = 'on'") {
		t.Error("the shares of the replaced file count against the cap of 512 events")
	}
}

func TestGuardedCompletionHoldsADestinationConflict(t *testing.T) {
	for _, name := range []string{"ancestry", "binding"} {
		t.Run(name, func(t *testing.T) { testGuardedCompletionHold(t, name == "binding") })
	}
}

func testGuardedCompletionHold(t *testing.T, otherName bool) {
	uploadID, parentID, incarnation, key := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	session := openSession(uploadID)
	session.Guarded, session.ParentID = true, dbtypes.UUID(parentID)
	fingerprint := [32]byte{1}
	boundName := session.Name
	if otherName {
		boundName = "other.bin"
	}
	actor := int64(1001)
	pool, log := tracedPool(t, map[string]any{
		"GetUploadSessionForUser":      session,
		"LockUploadSessionForUser":     session,
		"GetRequestAdmissionForActor":  &sqlcgen.RequestAdmission{ID: dbtypes.UUID(uuid.New()), UserID: 1001, RequestFingerprint: fingerprint[:], UploadID: dbtypes.UUID(uploadID)},
		"GetGuardedUploadBinding":      &sqlcgen.GuardedUploadBinding{UploadID: dbtypes.UUID(uploadID), ParentID: dbtypes.UUID(parentID), Name: boundName, RecoveryIncarnation: dbtypes.UUID(incarnation)},
		"GetRecoveryIncarnation":       &struct{ ID pgtype.UUID }{dbtypes.UUID(incarnation)},
		"HasPhysicalDeletionFence":     &struct{ Fenced bool }{},
		"IsLifecycleDestinationActive": &struct{ Active bool }{true},
		"SetUploadGuardConflict":       session,
	})
	service := NewService(pool)
	if err := service.BindLifecycle(lifecycle.NewService(pool, nil)); err != nil {
		t.Fatal(err)
	}
	algorithm, hash := "blake3", "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
	_, err := service.Complete(t.Context(), CompleteInput{
		UserID: 1001, UploadID: uploadID, HashAlgorithm: &algorithm, HashValue: &hash, Guarded: true, RecoveryIncarnation: incarnation,
		Admission: &lifecycle.RequestAdmissionInput{Scope: lifecycle.RequestScope{ActorUserID: &actor}, RequestKey: key, RequestFingerprint: fingerprint},
	})
	if !errors.Is(err, ErrGuardConflict) {
		t.Fatalf("Complete() error = %v", err)
	}
	if !log.ran("-- name: SetUploadGuardConflict") {
		t.Fatal("the conflict was not held: the same completion can succeed later")
	}
}

func TestGuardedCreateReplayRequiresItsIncarnation(t *testing.T) {
	incarnation, key := uuid.New(), uuid.New()
	session := &sqlcgen.UploadSession{Guarded: true, Name: "new.bin"}
	db := &fakedb.Tx{Answer: func(name string, _ []any) any {
		switch name {
		case "GetGuardedUploadBinding":
			return []*sqlcgen.GuardedUploadBinding{{Name: session.Name, RequestKey: dbtypes.UUID(key), RecoveryIncarnation: dbtypes.UUID(incarnation)}}
		case "GetRecoveryIncarnation":
			return []*struct{ ID pgtype.UUID }{{dbtypes.UUID(incarnation)}}
		}
		return nil
	}}
	in := CreateInput{UserID: 1001, Name: session.Name, Admission: &lifecycle.RequestAdmissionInput{RequestKey: key}}
	for supplied, want := range map[uuid.UUID]error{incarnation: nil, uuid.New(): ErrRecoveryChanged} {
		in.Guard = &GuardInput{RecoveryIncarnation: supplied}
		if err := (&Service{}).verifyGuardedBinding(t.Context(), sqlcgen.New(db), session, in); !errors.Is(err, want) {
			t.Fatalf("replay with current=%t: %v, want %v", supplied == incarnation, err, want)
		}
	}
}

func TestAbortTakesAnOldPartSize(t *testing.T) {
	uploadID := uuid.New()
	for name, tc := range map[string]struct {
		change func(*sqlcgen.UploadSession)
		want   error
	}{
		"part size of 2.0.19": {change: func(s *sqlcgen.UploadSession) { s.PartSize = 10 << 20 }},
		"expired":             {change: func(s *sqlcgen.UploadSession) { s.ExpiresAt = dbtypes.Time(time.Now().Add(-time.Hour)) }, want: ErrExpired},
		"completing":          {change: func(s *sqlcgen.UploadSession) { s.State = sqlcgen.UploadStateCompleting }, want: ErrInvalidState},
	} {
		t.Run(name, func(t *testing.T) {
			session := openSession(uploadID)
			tc.change(session)
			pool := onepool.New(t, map[string]any{"LockUploadSessionForUser": session, "AbortUploadSession": session})
			if _, err := NewService(pool).Abort(t.Context(), 1001, uploadID); !errors.Is(err, tc.want) {
				t.Fatalf("Abort() error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestOrdinaryUploadsTakeTheLargeSizesOfOldClients(t *testing.T) {
	for mib, want := range map[int64]int64{2000: 2000, 2016: 2000, 2032: 2000, 2048: 2000, 2001: 0, 2064: 0} {
		in := CreateInput{UserID: 1001, Name: "a", ExpectedSize: 1, PartSize: mib << 20, ModTime: time.Now()}
		err := normalizeCreateInput(&in)
		if (want == 0 && !errors.Is(err, ErrInvalidInput)) || (want != 0 && (err != nil || in.PartSize != want<<20)) {
			t.Errorf("%d MiB = %d, %v; want %d MiB", mib, in.PartSize>>20, err, want)
		}
	}
}

func TestUploadsTakeOnlyDatesThatAListingCanCarry(t *testing.T) {
	for value, want := range map[string]error{
		"9999-12-31T23:59:59-05:00": dbtypes.ErrDate, "0000-12-31T23:59:59Z": dbtypes.ErrDate, "0001-01-01T00:00:00+05:00": dbtypes.ErrDate,
		"9999-12-31T23:59:59Z": nil, "1901-02-03T04:05:06+01:39": nil, "0001-01-01T00:00:00Z": nil,
	} {
		date, err := time.Parse(time.RFC3339, value)
		if err != nil {
			t.Fatal(err)
		}
		if err := normalizeCreateInput(&CreateInput{UserID: 1001, Name: "a", ExpectedSize: 1, PartSize: 16 << 20, ModTime: date}); !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", value, err, want)
		}
	}
}

// An import of a normal folder: 1,000 files in 10 folders.
func TestImportBatchLooksEachFolderUpOnce(t *testing.T) {
	const files, folders = 1000, 10
	batchID := uuid.New()
	spec, fingerprint := importSpec(nil, "/library", ""), [32]byte{1}
	remainder := importRemainder([]string{"library"})
	ids := map[string]uuid.UUID{}
	children := 0
	db := &fakedb.Tx{Answer: func(name string, args []any) any {
		switch name {
		case "LockImportBatch":
			return []*sqlcgen.ImportBatch{{RequestFingerprint: fingerprint[:]}}
		case "ListImportDestinationPins":
			pin := sqlcgen.ImportDestinationPin{AnchorIsRoot: true, SpecFingerprint: spec[:], RemainderFingerprint: remainder[:], RemainderSegments: 1}
			batch, source := pin, pin
			batch.DestinationOrdinal, source.DestinationOrdinal = -1, 0
			return []*sqlcgen.ImportDestinationPin{&batch, &source}
		case "ResolveActiveChild":
			if id, ok := ids[args[2].(string)]; ok {
				return []*sqlcgen.File{{ID: dbtypes.UUID(id), Kind: sqlcgen.FileKindFolder}}
			}
		case "CreateFolder":
			id := args[0].(pgtype.UUID)
			ids[args[3].(string)] = uuid.UUID(id.Bytes)
			return []*sqlcgen.File{{ID: id, Kind: sqlcgen.FileKindFolder}}
		case "IsLifecycleDestinationActive":
			return []*struct{ Active bool }{{true}}
		case "InsertImportChildren":
			for _, arg := range args {
				if encoded, ok := arg.([]byte); ok {
					var rows []map[string]any
					if err := json.Unmarshal(encoded, &rows); err != nil {
						return err
					}
					children = len(rows)
					return int64(len(rows))
				}
			}
		case "DispatchImportBatch":
			return int64(1)
		}
		return nil
	}}
	service := &Service{queries: sqlcgen.New(db)}
	in := ReserveImportBatchInput{UserID: 1001, BatchID: batchID, OriginJobID: 1, RequestFingerprint: fingerprint, Destination: "/library", SourceDestinations: []string{""}}
	for i := range files {
		in.Sources = append(in.Sources, ImportSourceDestination{AttemptID: uuid.New(), SourceIndex: int32(i), Directory: string(rune('a' + i%folders))})
	}
	reserved, err := service.ReserveImportBatchTx(t.Context(), db, in)
	if err != nil {
		t.Fatal(err)
	}
	record := RecordImportChildrenInput{UserID: 1001, BatchID: batchID, OriginJobID: 1, Destinations: reserved}
	for i, source := range reserved.Sources {
		if source.ParentID == nil || *source.ParentID != ids[in.Sources[i].Directory] {
			t.Fatalf("file %d goes to %v", i, source.ParentID)
		}
		record.Children = append(record.Children, ImportChild{AttemptID: source.AttemptID, SourceIndex: source.SourceIndex, JobID: int64(i + 1)})
	}
	if err := service.RecordImportChildrenTx(t.Context(), db, record); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, n := range db.Take() {
		total += n
	}
	if children != files || total > 5*folders {
		t.Fatalf("%d children with %d queries, want %d with at most %d", children, total, files, 5*folders)
	}
}
