//go:build integration

package uploads_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestCompletionReceiptReplacesTransferHistory(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedUploadOwner(t, db.Pool, 1001, 9001)
	parentID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO files(id,user_id,name,kind,size,encryption,status,mod_time)
VALUES ($1,1001,'destination','folder',0,false,'active',now())`, parentID); err != nil {
		t.Fatal(err)
	}
	svc, policy := newUploadFixtureService(t, db.Pool)
	session, err := svc.Create(ctx, uploads.CreateInput{
		UserID: 1001, ParentID: &parentID, Name: "receipt.bin", ExpectedSize: 4, PartSize: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := mustUploadUUID(t, session.ID)
	claimAndStore(t, ctx, svc, uploadID, 1, []byte("data"), 101, policy)

	// Simultaneous completion requests must publish once even when the losing
	// request's SELECT FOR UPDATE observes that the session has been deleted.
	type result struct {
		file *sqlcgen.File
		err  error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			file, err := svc.Complete(ctx, uploads.CompleteInput{UserID: 1001, UploadID: uploadID, NoManifest: true})
			results <- result{file, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil || second.err != nil {
		t.Fatalf("concurrent completion: %v, %v", first.err, second.err)
	}
	if first.file.ID != second.file.ID {
		t.Fatal("completion published two files")
	}
	fileID := mustUploadUUID(t, first.file.ID)
	var sessions, parts, receipts, publishedParts int
	if err := db.Pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM upload_sessions WHERE id=$1),
 (SELECT count(*) FROM upload_parts WHERE upload_id=$1),
 (SELECT count(*) FROM upload_completion_receipts WHERE upload_id=$1),
 (SELECT count(*) FROM file_parts WHERE file_id=$2)`, uploadID, fileID).
		Scan(&sessions, &parts, &receipts, &publishedParts); err != nil {
		t.Fatal(err)
	}
	if sessions != 0 || parts != 0 || receipts != 1 || publishedParts != 1 {
		t.Fatalf("sessions=%d parts=%d receipts=%d published parts=%d", sessions, parts, receipts, publishedParts)
	}
	part, err := svc.GetPart(ctx, 1001, uploadID, 1)
	if err != nil || part.MessageID.Int64 != 101 || part.State != sqlcgen.UploadPartStateStored {
		t.Fatalf("completed part retry: %+v, %v", part, err)
	}
	for _, lookup := range []func() error{
		func() error { _, err := svc.Get(ctx, 2002, uploadID); return err },
		func() error {
			_, err := svc.Complete(ctx, uploads.CompleteInput{UserID: 2002, UploadID: uploadID, NoManifest: true})
			return err
		},
		func() error { _, err := svc.GetPart(ctx, 2002, uploadID, 1); return err },
	} {
		if err := lookup(); !errors.Is(err, uploads.ErrNotFound) {
			t.Fatalf("cross-user receipt lookup: %v", err)
		}
	}
	// Shared-folder retries must authorize the original destination, not a
	// new location chosen by moving the published file.
	if _, err := db.Pool.Exec(ctx, `UPDATE files SET parent_id=NULL WHERE id=$1`, fileID); err != nil {
		t.Fatal(err)
	}
	completed, err := svc.GetAnyOwner(ctx, uploadID)
	if err != nil || mustUploadUUID(t, completed.ParentID) != parentID || completed.State != sqlcgen.UploadStateCompleted {
		t.Fatalf("original completion destination: %+v, %v", completed, err)
	}
	if _, err := db.Pool.Exec(ctx, `DELETE FROM files WHERE id=$1`, fileID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Complete(ctx, uploads.CompleteInput{UserID: 1001, UploadID: uploadID, NoManifest: true}); !errors.Is(err, uploads.ErrNotFound) {
		t.Fatalf("receipt after file deletion: %v", err)
	}
}

func TestCompletionReceiptFailureRollsBackPublication(t *testing.T) {
	// A silently skipped insert (0 rows) must fail like a raised error.
	for name, body := range map[string]string{"raised": "RAISE EXCEPTION 'receipt persistence failed';", "skipped": "RETURN NULL;"} {
		t.Run(name, func(t *testing.T) {
			db := testpostgres.New(t)
			ctx := context.Background()
			seedUploadOwner(t, db.Pool, 1001, 9001)
			svc, policy := newUploadFixtureService(t, db.Pool)
			session, err := svc.Create(ctx, uploads.CreateInput{
				UserID: 1001, Name: "atomic.bin", ExpectedSize: 4, PartSize: 4,
			})
			if err != nil {
				t.Fatal(err)
			}
			uploadID := mustUploadUUID(t, session.ID)
			claimAndStore(t, ctx, svc, uploadID, 1, []byte("data"), 101, policy)
			if _, err := db.Pool.Exec(ctx, `
CREATE FUNCTION reject_completion_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN `+body+` END $$;
CREATE TRIGGER reject_receipt BEFORE INSERT ON upload_completion_receipts
FOR EACH ROW EXECUTE FUNCTION reject_completion_receipt();`); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Complete(ctx, uploads.CompleteInput{UserID: 1001, UploadID: uploadID, NoManifest: true}); err == nil {
				t.Fatal("expected receipt insertion failure")
			}
			var files, parts, receipts int
			if err := db.Pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM files),
 (SELECT count(*) FROM upload_parts WHERE upload_id=$1),
 (SELECT count(*) FROM upload_completion_receipts)`, uploadID).Scan(&files, &parts, &receipts); err != nil {
				t.Fatal(err)
			}
			retained, err := svc.Get(ctx, 1001, uploadID)
			if err != nil || retained.State != sqlcgen.UploadStateOpen || files != 0 || parts != 1 || receipts != 0 {
				t.Fatalf("rollback: session=%+v err=%v files=%d parts=%d receipts=%d", retained, err, files, parts, receipts)
			}
		})
	}
}

func completePlainFixture(t *testing.T, in uploads.CompleteInput) (*testpostgres.Database, *uploads.Service, uuid.UUID, *sqlcgen.File) {
	t.Helper()
	db := testpostgres.New(t)
	ctx := context.Background()
	seedUploadOwner(t, db.Pool, 1001, 9001)
	svc, policy := newUploadFixtureService(t, db.Pool)
	session, err := svc.Create(ctx, uploads.CreateInput{UserID: 1001, Name: "plain.bin", ExpectedSize: 4, PartSize: 4})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := mustUploadUUID(t, session.ID)
	claimAndStore(t, ctx, svc, uploadID, 1, []byte("data"), 101, policy)
	in.UserID, in.UploadID = 1001, uploadID
	file, err := svc.Complete(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	return db, svc, uploadID, file
}

func TestCompletePlainSessionWritesReceiptAndDeletesSession(t *testing.T) {
	db, _, uploadID, file := completePlainFixture(t, uploads.CompleteInput{Size: 4})
	var sessions, receipts int
	if err := db.Pool.QueryRow(context.Background(), `SELECT
 (SELECT count(*) FROM upload_sessions WHERE id=$1),
 (SELECT count(*) FROM upload_completion_receipts WHERE upload_id=$1 AND file_id=$2)`, uploadID, mustUploadUUID(t, file.ID)).Scan(&sessions, &receipts); err != nil {
		t.Fatal(err)
	}
	if sessions != 0 || receipts != 1 {
		t.Fatalf("sessions=%d receipts=%d", sessions, receipts)
	}
}

func TestRepeatCompleteAfterSessionDeletedReturnsSameFile(t *testing.T) {
	_, svc, uploadID, file := completePlainFixture(t, uploads.CompleteInput{Size: 4})
	for _, in := range []uploads.CompleteInput{{Size: 4}, {NoManifest: true}} {
		in.UserID, in.UploadID = 1001, uploadID
		again, err := svc.Complete(context.Background(), in)
		if err != nil || again.ID != file.ID {
			t.Fatalf("replay %+v = %+v, %v", in, again, err)
		}
	}
	if _, err := svc.Complete(context.Background(), uploads.CompleteInput{UserID: 1001, UploadID: uploadID, Size: 5}); !errors.Is(err, uploads.ErrInvalidState) {
		t.Fatalf("mismatched replay = %v", err)
	}
}

func TestGetPartAfterSessionDeletedReadsReceipt(t *testing.T) {
	_, svc, uploadID, _ := completePlainFixture(t, uploads.CompleteInput{Size: 4})
	_, checksum := hashMetadata([]byte("data"))
	part, err := svc.GetPart(context.Background(), 1001, uploadID, 1)
	if err != nil || part.MessageID.Int64 != 101 || part.PlainSize != 4 || !part.Checksum.Valid || part.Checksum.String != checksum {
		t.Fatalf("completed part = %+v, %v", part, err)
	}
	parts, err := svc.ListParts(context.Background(), uploads.ListPartsInput{UserID: 1001, UploadID: uploadID, Limit: 10})
	if err != nil || len(parts) != 1 || parts[0].MessageID.Int64 != 101 || parts[0].CreatedAt != part.CreatedAt {
		t.Fatalf("completed part list = %+v, %v", parts, err)
	}
}

// 2.0.19 left neither receipts nor aliases for the parts of its completed uploads.
func TestListPartsOfAnUploadCompletedBeforeTheUpgrade(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	seedUploadOwner(t, db.Pool, 1001, 9001)
	svc, _ := newUploadFixtureService(t, db.Pool)
	fileID, uploadID := uuid.New(), uuid.New()
	for _, query := range []string{
		"INSERT INTO files(id,user_id,name,kind,size,mod_time) SELECT $1,1001,'legacy.bin','file',8,now() WHERE $2::uuid IS NOT NULL",
		"INSERT INTO file_parts(file_id,part_no,channel_id,message_id,plain_size,stored_size) SELECT $1,n,9001,700+n,4,4 FROM generate_series(1,2) n WHERE $2::uuid IS NOT NULL",
		"INSERT INTO upload_completion_receipts(upload_id,file_id,part_size,expires_at) VALUES($2,$1,4,now())",
	} {
		if _, err := db.Pool.Exec(ctx, query, fileID, uploadID); err != nil {
			t.Fatal(err)
		}
	}
	parts, err := svc.ListParts(ctx, uploads.ListPartsInput{UserID: 1001, UploadID: uploadID, Limit: 10})
	if err != nil || len(parts) != 2 {
		t.Fatalf("legacy part list = %+v, %v", parts, err)
	}
	for i, listed := range parts {
		single, err := svc.GetPart(ctx, 1001, uploadID, int32(i+1))
		if err != nil || listed.MessageID != single.MessageID || listed.CreatedAt != single.CreatedAt || listed.UpdatedAt != single.UpdatedAt {
			t.Fatalf("part %d: listed %+v, single %+v, %v", i+1, listed, single, err)
		}
	}
}

func TestCompleteWithoutManifestBodySucceedsForPlainSession(t *testing.T) {
	_, _, _, file := completePlainFixture(t, uploads.CompleteInput{NoManifest: true})
	if !file.Size.Valid || file.Size.Int64 != 4 || !file.HashValue.Valid || file.HashValue.String != b1SourceRoot([]byte("data")) {
		t.Fatalf("bodyless completion = %+v", file)
	}
}

func TestLeaseLookupReportsCompletionReceiptReadFailure(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	svc, _ := newUploadFixtureService(t, db.Pool)
	if _, err := db.Pool.Exec(ctx, "ALTER TABLE upload_completion_receipts RENAME TO upload_completion_receipts_unavailable"); err != nil {
		t.Fatal(err)
	}
	err := svc.RenewPart(ctx, uploads.RenewPartInput{UploadID: uuid.New(), PartNo: 1, LeaseToken: uuid.New()})
	if err == nil || errors.Is(err, uploads.ErrLeaseLost) || errors.Is(err, uploads.ErrInvalidState) {
		t.Fatalf("receipt read failure reported as %v", err)
	}
}
