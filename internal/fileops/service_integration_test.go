//go:build integration

package fileops

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/testutil/querytrace"
)

func TestCopyWideFolderUsesSetBasedCatalogQueries(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true)"); err != nil {
		t.Fatal(err)
	}
	sourceID, destinationID := uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,encryption,status,mod_time)
VALUES ($1,1001,'source','folder',false,'active',now()),
       ($2,1001,'destination','folder',false,'active',now())`, sourceID, destinationID); err != nil {
		t.Fatal(err)
	}
	seedBulkRows(t, ctx, db.Pool, `
WITH children AS (
  INSERT INTO files (user_id,parent_id,name,kind,size,encryption,status,mod_time)
  SELECT 1001, $1, 'child-' || value, 'file', 1, false, 'active', now()
  FROM generate_series(1, 1000) AS value
  RETURNING id
)
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
SELECT id, 1, 9001, row_number() OVER ()::bigint, 1, 1, repeat('a',64), decode(repeat('ab',32),'hex')
FROM children`, sourceID)
	messages := make(map[int64][]byte, 1000)
	for id := int64(1); id <= 1000; id++ {
		messages[id] = []byte{'x'}
	}
	storage := &fileStorage{messages: messages, nextID: 1000}
	tracer := &querytrace.Counter{}
	config, err := pgxpool.ParseConfig(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	service, err := NewService(pool, catalog.NewService(pool, nil), channels.NewService(pool, nil, channels.Config{PartLimit: 2000}), storage)
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	if _, err := service.Copy(ctx, CopyInput{UserID: 1001, FileID: sourceID, ParentID: &destinationID}); err != nil {
		t.Fatalf("Copy() error = %v", err)
	}
	for _, name := range []string{"ListFilePartsByFileIDs", "GetSelectedChannel", "CountChannelStoredMessages", "InsertCopiedFiles", "InsertCopiedFileParts"} {
		if got := tracer.Count(name); got != 1 {
			t.Fatalf("%s queries = %d, want 1", name, got)
		}
	}
	for _, name := range []string{"ListFileParts", "InsertCopiedFile", "InsertCopiedFilePart"} {
		if got := tracer.Count(name); got != 0 {
			t.Fatalf("%s queries = %d, want 0", name, got)
		}
	}
}

func TestCleanTrashMarksAllUserTrashDeletionPending(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001), (1002)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true)"); err != nil {
		t.Fatal(err)
	}
	trashedA, trashedB, active, otherUser := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,size,encryption,status,mod_time,deleted_at)
VALUES
($1,1001,'a','file',0,false,'trashed',now(),now()),
($2,1001,'b','folder',NULL,false,'trashed',now(),now()),
($3,1001,'active','file',0,false,'active',now(),NULL),
($4,1002,'other','file',0,false,'trashed',now(),now())`, trashedA, trashedB, active, otherUser); err != nil {
		t.Fatal(err)
	}
	catalogService := catalog.NewService(db.Pool, nil)
	channelService := channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100})
	service, err := NewService(db.Pool, catalogService, channelService, &fileStorage{messages: map[int64][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	count, err := service.CleanTrash(ctx, 1001)
	if err != nil {
		t.Fatalf("CleanTrash() error = %v", err)
	}
	if count != 2 {
		t.Fatalf("CleanTrash() count = %d, want 2", count)
	}
	for _, tc := range []struct {
		id   uuid.UUID
		want string
	}{
		{trashedA, "deletion_pending"},
		{trashedB, "deletion_pending"},
		{active, "active"},
		{otherUser, "trashed"},
	} {
		var status string
		if err := db.Pool.QueryRow(ctx, "SELECT status::text FROM files WHERE id = $1", tc.id).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status != tc.want {
			t.Fatalf("file %s status = %s, want %s", tc.id, status, tc.want)
		}
	}
}

func TestQueuePurgeMarksSubtreeWithoutDeletingTelegramMessages(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	rootID, childID := uuid.New(), uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,parent_id,name,kind,size,encryption,status,mod_time,deleted_at)
VALUES
($1,1001,NULL,'folder','folder',NULL,false,'trashed',now(),now()),
($2,1001,$1,'child','file',1,false,'trashed',now(),now())`, rootID, childID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
VALUES ($1,1,9001,10,1,1,repeat('a',64),decode(repeat('ab',32),'hex'))`, childID); err != nil {
		t.Fatal(err)
	}
	storage := &fileStorage{messages: map[int64][]byte{10: []byte("data")}}
	service, err := NewService(db.Pool, catalog.NewService(db.Pool, nil), channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100}), storage)
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	if err := service.QueuePurge(ctx, 1001, rootID); err != nil {
		t.Fatalf("QueuePurge() error = %v", err)
	}
	for _, id := range []uuid.UUID{rootID, childID} {
		var status sqlcgen.FileStatus
		if err := db.Pool.QueryRow(ctx, "SELECT status FROM files WHERE id = $1", id).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status != sqlcgen.FileStatusDeletionPending {
			t.Fatalf("file %s status = %s", id, status)
		}
	}
	if calls := storage.deleteCallsSnapshot(); len(calls) != 0 {
		t.Fatalf("DeleteMessages() calls = %d, want 0", len(calls))
	}
	if got := storage.message(10); !bytes.Equal(got, []byte("data")) {
		t.Fatalf("queued Telegram message = %q", got)
	}
}

func TestCopyAndPurgeUseIndependentTelegramMessages(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true)"); err != nil {
		t.Fatal(err)
	}
	sourceID := insertStoredFile(t, db, "source.bin", 10)
	storage := &fileStorage{messages: map[int64][]byte{10: []byte("data")}, nextID: 100}
	catalogService := catalog.NewService(db.Pool, nil)
	channelService := channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100})
	service, err := NewService(db.Pool, catalogService, channelService, storage)
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	name := "copy.bin"
	copied, err := service.Copy(ctx, CopyInput{UserID: 1001, FileID: sourceID, Name: &name})
	if err != nil {
		t.Fatalf("Copy() error = %v", err)
	}
	copiedID, _ := dbtypes.GoogleUUID(copied.ID)
	parts, err := catalogService.Parts(ctx, 1001, copiedID)
	if err != nil || len(parts) != 1 {
		t.Fatalf("copied parts = %#v, %v", parts, err)
	}
	if parts[0].MessageID == 10 || parts[0].MessageID != 101 {
		t.Fatalf("copied message id = %d", parts[0].MessageID)
	}
	if got := storage.message(101); !bytes.Equal(got, []byte("data")) {
		t.Fatalf("copied Telegram payload = %q", got)
	}

	if _, err := catalogService.Trash(ctx, 1001, sourceID); err != nil {
		t.Fatal(err)
	}
	if err := service.Purge(ctx, 1001, sourceID); err != nil {
		t.Fatalf("Purge() error = %v", err)
	}
	if _, err := catalogService.Get(ctx, 1001, sourceID); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("purged source lookup error = %v", err)
	}
	if got := storage.message(10); got != nil {
		t.Fatalf("source Telegram message survived: %q", got)
	}
	if got := storage.message(101); !bytes.Equal(got, []byte("data")) {
		t.Fatalf("copy was corrupted by purge: %q", got)
	}

	folderID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,encryption,status,mod_time)
VALUES ($1,1001,'folder','folder',false,'active',now())`, folderID); err != nil {
		t.Fatal(err)
	}
	childID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,parent_id,name,kind,mime_type,size,encryption,status,mod_time)
VALUES ($1,1001,$2,'child.bin','file','application/octet-stream',4,false,'active',now())`, childID, folderID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
VALUES ($1,1,9001,30,4,4,repeat('c',64),decode(repeat('cd',32),'hex'))`, childID); err != nil {
		t.Fatal(err)
	}
	storage.mu.Lock()
	storage.messages[30] = []byte("tree")
	storage.mu.Unlock()
	folderName := "folder-copy"
	copiedFolder, err := service.Copy(ctx, CopyInput{UserID: 1001, FileID: folderID, Name: &folderName})
	if err != nil {
		t.Fatalf("Copy(folder) error = %v", err)
	}
	copiedFolderID, _ := dbtypes.GoogleUUID(copiedFolder.ID)
	children, err := catalogService.List(ctx, catalog.ListInput{UserID: 1001, ParentID: &copiedFolderID, Limit: 10})
	if err != nil || len(children) != 1 || children[0].Name != "child.bin" {
		t.Fatalf("copied children = %#v, %v", children, err)
	}
	copiedChildID, _ := dbtypes.GoogleUUID(children[0].ID)
	childParts, err := catalogService.Parts(ctx, 1001, copiedChildID)
	if err != nil || len(childParts) != 1 || childParts[0].MessageID == 30 {
		t.Fatalf("copied child parts = %#v, %v", childParts, err)
	}
	if got := storage.message(childParts[0].MessageID); !bytes.Equal(got, []byte("tree")) {
		t.Fatalf("copied tree payload = %q", got)
	}

	failedID := insertStoredFile(t, db, "failed.bin", 20)
	ownFileopsFixtureParts(t, service)
	storage.mu.Lock()
	storage.messages[20] = []byte("fail")
	storage.deleteErr = errors.New("Telegram unavailable")
	storage.mu.Unlock()
	if _, err := catalogService.Trash(ctx, 1001, failedID); err != nil {
		t.Fatal(err)
	}
	if err := service.Purge(ctx, 1001, failedID); err == nil {
		t.Fatal("expected purge failure")
	}
	failed, err := catalogService.Get(ctx, 1001, failedID)
	if err != nil {
		t.Fatalf("get failed purge row: %v", err)
	}
	if failed.Status != sqlcgen.FileStatusDeletionPending {
		t.Fatalf("failed purge status = %s", failed.Status)
	}
	storage.mu.Lock()
	storage.deleteErr = nil
	storage.mu.Unlock()
	if _, err := db.Pool.Exec(ctx, "UPDATE remote_write_receipts SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE cleanup_code='remote_delete_failed'"); err != nil {
		t.Fatal(err)
	}
	if err := service.Purge(ctx, 1001, failedID); err != nil {
		t.Fatalf("retry Purge() error = %v", err)
	}
	if _, err := catalogService.Get(ctx, 1001, failedID); !errors.Is(err, catalog.ErrNotFound) {
		t.Fatalf("get retried purge row error = %v, want not found", err)
	}
}

func TestCopyLeavesTrashedEntriesBehind(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	catalogService := catalog.NewService(db.Pool, nil)
	service, err := NewService(db.Pool, catalogService, channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100}), &fileStorage{})
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	folder := func(name string, parent *uuid.UUID) uuid.UUID {
		file, err := catalogService.CreateFolder(ctx, catalog.CreateFolderInput{UserID: 1001, ParentID: parent, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return uuid.UUID(file.ID.Bytes)
	}
	source := folder("source", nil)
	folder("kept", &source)
	trashed := folder("trashed", &source)
	folder("inside", &trashed)
	if _, err := catalogService.Trash(ctx, 1001, trashed); err != nil {
		t.Fatal(err)
	}
	name := "copy"
	copied, err := service.Copy(ctx, CopyInput{UserID: 1001, FileID: source, Name: &name})
	if err != nil {
		t.Fatalf("Copy() error = %v", err)
	}
	copiedID := uuid.UUID(copied.ID.Bytes)
	entries, err := catalogService.List(ctx, catalog.ListInput{UserID: 1001, Scope: "recursive", ScopeFolderID: &copiedID, Limit: 10})
	if err != nil || len(entries) != 1 || entries[0].Name != "kept" {
		t.Fatalf("copied entries = %#v, %v, want only the active one", entries, err)
	}
}

func TestPurgeManyGroupsTelegramMessagesByChannel(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true)"); err != nil {
		t.Fatal(err)
	}
	seedBulkRows(t, ctx, db.Pool, `
WITH files AS (
    INSERT INTO files (user_id,name,kind,size,encryption,status,mod_time,deleted_at)
    SELECT 1001, 'pending-' || value, 'file', 1, false, 'deletion_pending', now(), now()
    FROM generate_series(1, 1000) AS value
    RETURNING id
)
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
SELECT id, 1, 9001, row_number() OVER ()::bigint, 1, 1, repeat('b',64), decode(repeat('ab',32),'hex')
FROM files
`)
	rows, err := db.Pool.Query(ctx, "SELECT id FROM files WHERE user_id = 1001 AND status = 'deletion_pending'")
	if err != nil {
		t.Fatal(err)
	}
	var fileIDs []uuid.UUID
	for rows.Next() {
		var fileID uuid.UUID
		if err := rows.Scan(&fileID); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		fileIDs = append(fileIDs, fileID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	storage := &fileStorage{}
	service, err := NewService(db.Pool, catalog.NewService(db.Pool, nil), channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100}), storage)
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	if err := service.PurgeMany(ctx, 1001, fileIDs); err != nil {
		t.Fatalf("PurgeMany() error = %v", err)
	}
	deleteCalls := storage.deleteCallsSnapshot()
	if len(deleteCalls) != 1 || len(deleteCalls[0]) != 1000 {
		t.Fatalf("DeleteMessages() calls = %d with sizes %v, want one call of 1000", len(deleteCalls), sliceLengths(deleteCalls))
	}
	var remaining int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM files WHERE user_id = 1001").Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("remaining files = %d, want 0", remaining)
	}
}

func TestPurgeWideFolderUsesDepthBatchedQueries(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true)"); err != nil {
		t.Fatal(err)
	}
	rootID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,encryption,status,mod_time,deleted_at)
VALUES ($1,1001,'folder','folder',false,'trashed',now(),now())`, rootID); err != nil {
		t.Fatal(err)
	}
	seedBulkRows(t, ctx, db.Pool, `
WITH children AS (
    INSERT INTO files (user_id,parent_id,name,kind,size,encryption,status,mod_time,deleted_at)
    SELECT 1001, $1, 'child-' || value, 'file', 1, false, 'trashed', now(), now()
    FROM generate_series(1, 1000) AS value
    RETURNING id
)
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
SELECT id, 1, 9001, row_number() OVER ()::bigint, 1, 1, repeat('b',64), decode(repeat('ab',32),'hex')
FROM children`, rootID)

	tracer := &purgeQueryTracer{}
	config, err := pgxpool.ParseConfig(db.URL)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	service, err := NewService(pool, catalog.NewService(pool, nil), channels.NewService(pool, nil, channels.Config{PartLimit: 100}), &fileStorage{})
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	if err := service.Purge(ctx, 1001, rootID); err != nil {
		t.Fatalf("Purge() error = %v", err)
	}
	if got := tracer.count("TryAdvisoryLocks"); got != 0 {
		t.Fatalf("obsolete root-only advisory lock queries = %d, want 0", got)
	}
	if got := tracer.count("LockHierarchyAdmissions"); got != 2 {
		t.Fatalf("hierarchy locks = %d, want one to mark and one to finalize", got)
	}
	if got := tracer.count("LoadFileSubtrees"); got != 1 {
		t.Fatalf("LoadFileSubtrees queries = %d, want 1", got)
	}
	if got := tracer.count("DeleteFileCatalogRowsByIDs"); got != 2 {
		t.Fatalf("DeleteFileCatalogRowsByIDs queries = %d, want 2", got)
	}
}

// Reading the status of every receipt for each part of a batch would take minutes here.
func TestPurgeLargeBatchBesideLargeReceiptLedger(t *testing.T) {
	f := newPurgeFixture(t)
	ctx := context.Background()
	seedBulkRows(t, ctx, f.pool, `
WITH library AS (
    INSERT INTO files (user_id,name,kind,size,status,mod_time)
    SELECT 1001, 'library-' || value, 'file', 10, 'active', now() FROM generate_series(1, 2000) AS value
    RETURNING id
), parts AS (
    INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size)
    SELECT id, part_no, 9002, row_number() OVER ()::bigint, 1, 1 FROM library, generate_series(1, 10) AS part_no
    RETURNING file_id, part_no, channel_id, message_id
)
INSERT INTO remote_write_receipts (id,row_kind,user_id,channel_id,message_id,origin_kind,part_no,lease_token,result_file_id,lease_expires_at,state)
SELECT gen_random_uuid(), 'message_attempt', 1001, channel_id, message_id, 'legacy', part_no, gen_random_uuid(), file_id, now(), 'bound' FROM parts`)
	root := f.folder(t, "wide", 300, 8)
	if err := f.service.Purge(ctx, 1001, root); err != nil {
		t.Fatalf("Purge() error = %v", err)
	}
	if deleted := f.deleted(); deleted != 2400 {
		t.Fatalf("deleted messages = %d, want 2400", deleted)
	}
	var files, parts, receipts int
	if err := f.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM files),(SELECT count(*) FROM file_parts),(SELECT count(*) FROM remote_write_receipts WHERE state='bound')").Scan(&files, &parts, &receipts); err != nil {
		t.Fatal(err)
	}
	if files != 2000 || parts != 20000 || receipts != 20000 {
		t.Fatalf("library has %d files, %d parts and %d receipts", files, parts, receipts)
	}
}

// A folder, and a file, that do not fit into one transaction are purged in several.
func TestPurgeEntriesTooLargeForOneTransaction(t *testing.T) {
	f := newPurgeFixture(t)
	ctx := context.Background()
	if _, err := f.pool.Exec(ctx, `
CREATE FUNCTION slow_mark() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF (SELECT count(*) FROM changed) > 21 THEN
  PERFORM set_config('transaction_timeout', '0', true);
  PERFORM set_config('transaction_timeout', '100ms', true);
  PERFORM pg_sleep(6);
 END IF; RETURN NULL; END $$;
CREATE TRIGGER slow_mark AFTER UPDATE ON files REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION slow_mark();
CREATE FUNCTION slow_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF (SELECT count(*) FROM changed) > 15 THEN RAISE EXCEPTION 'too slow' USING ERRCODE='57014'; END IF; RETURN NULL; END $$;
CREATE TRIGGER slow_delete AFTER DELETE ON files REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION slow_delete();
CREATE SEQUENCE refused_adoptions;
CREATE FUNCTION slow_adoption() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF current_setting('transaction_timeout') <> '0' AND (SELECT count(*) FROM changed) > 25 THEN PERFORM nextval('refused_adoptions'); RAISE EXCEPTION 'too slow' USING ERRCODE='57014'; END IF; RETURN NULL; END $$;
CREATE TRIGGER slow_adoption AFTER INSERT ON remote_write_receipts REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION slow_adoption()`); err != nil {
		t.Fatal(err)
	}
	folder := f.folder(t, "folder", 40, 1)
	if err := f.service.Purge(ctx, 1001, folder); err != nil {
		t.Fatalf("Purge(folder) error = %v", err)
	}
	if deleted := f.deleted(); deleted != 40 {
		t.Fatalf("deleted messages = %d, want 40", deleted)
	}
	parent := f.folder(t, "parent", 1, 30)
	if count, err := f.service.CleanTrash(ctx, 1001); err != nil || count != 2 {
		t.Fatalf("CleanTrash() = %d %v, want 2", count, err)
	}
	// Once together with its folder. Below a folder that is deleted, a file has no event and so no bound.
	if refused := f.sequence(t, "refused_adoptions"); refused != 1 {
		t.Fatalf("parts refused beside the status = %d times, want 1", refused)
	}
	if err := f.service.Purge(ctx, 1001, parent); err != nil {
		t.Fatalf("Purge(parent) error = %v", err)
	}
	var files, parts int
	if err := f.pool.QueryRow(ctx, "SELECT (SELECT count(*) FROM files),(SELECT count(*) FROM file_parts)").Scan(&files, &parts); err != nil {
		t.Fatal(err)
	}
	if deleted := f.deleted(); deleted != 70 || files != 0 || parts != 0 {
		t.Fatalf("deleted messages = %d, want 70; left %d files and %d parts", deleted, files, parts)
	}

	// A file that is its own root has an event: its parts are refused beside it, so its status is committed first.
	single := uuid.New()
	seedBulkRows(t, ctx, f.pool, `INSERT INTO files (id,user_id,name,kind,size,status,mod_time,deleted_at) VALUES ($1,1001,'single','file',30,'trashed',now(),now())`, single)
	seedBulkRows(t, ctx, f.pool, `INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size)
SELECT $1, part_no, 9001, 100000 + part_no, 1, 1 FROM generate_series(1, 30) AS part_no`, single)
	if count, err := f.service.CleanTrash(ctx, 1001); err != nil || count != 1 {
		t.Fatalf("CleanTrash(single) = %d %v, want 1", count, err)
	}
	if refused := f.sequence(t, "refused_adoptions"); refused != 2 {
		t.Fatalf("parts refused beside the event of their file = %d times, want 1 more", refused-1)
	}
	if err := f.service.Purge(ctx, 1001, single); err != nil {
		t.Fatalf("Purge(single) error = %v", err)
	}
	if deleted := f.deleted(); deleted != 100 {
		t.Fatalf("deleted messages = %d, want 100", deleted)
	}

	// Smaller transactions do not help a slow database or a purge that waited for its owner.
	if _, err := f.pool.Exec(ctx, `
DROP TRIGGER slow_mark ON files;
CREATE SEQUENCE marks;
CREATE FUNCTION refuse_mark() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM nextval('marks'); RAISE EXCEPTION 'too slow' USING ERRCODE='57014'; END $$;
CREATE TRIGGER refuse_mark AFTER UPDATE ON files FOR EACH STATEMENT EXECUTE FUNCTION refuse_mark()`); err != nil {
		t.Fatal(err)
	}
	slow := f.folder(t, "slow", 8, 1)
	if err := f.service.QueuePurge(ctx, 1001, slow); err == nil {
		t.Fatal("QueuePurge() in a slow database reported success")
	}
	alone := f.sequence(t, "marks")
	if alone != 5 {
		t.Fatalf("purge of 9 entries in a slow database = %d transactions, want 5", alone)
	}
	owner, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Rollback(ctx)
	if err := lifecycle.LockOwnerTx(ctx, owner, 1001); err != nil {
		t.Fatal(err)
	}
	queued := make(chan error, 1)
	go func() { queued <- f.service.QueuePurge(ctx, 1001, slow) }()
	time.Sleep(purgeOwnerWait + 500*time.Millisecond)
	if err := owner.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-queued; err == nil {
		t.Fatal("QueuePurge() after a long wait reported success")
	}
	if waited := f.sequence(t, "marks") - alone; waited != 1 {
		t.Fatalf("purge after a long wait = %d transactions, want 1", waited)
	}
}

type purgeFixture struct {
	pool    *pgxpool.Pool
	storage *fileStorage
	service *Service
}

func newPurgeFixture(t *testing.T) *purgeFixture {
	t.Helper()
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true),(9002,1001,'library',false)"); err != nil {
		t.Fatal(err)
	}
	storage := &fileStorage{}
	service, err := NewService(db.Pool, catalog.NewService(db.Pool, nil), channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100}), storage)
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	return &purgeFixture{pool: db.Pool, storage: storage, service: service}
}

func (f *purgeFixture) sequence(t *testing.T, name string) (value int) {
	t.Helper()
	if err := f.pool.QueryRow(context.Background(), "SELECT last_value FROM "+name).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

// folder puts a folder with files that were stored without receipts into the trash. A
// channel never uses a message id twice, so ids of purged parts stay used.
func (f *purgeFixture) folder(t *testing.T, name string, files, parts int) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	root := uuid.New()
	seedBulkRows(t, ctx, f.pool, `INSERT INTO files (id,user_id,name,kind,status,mod_time,deleted_at) VALUES ($1,1001,$2,'folder','trashed',now(),now())`, root, name)
	seedBulkRows(t, ctx, f.pool, `
WITH children AS (
    INSERT INTO files (user_id,parent_id,name,kind,size,status,mod_time,deleted_at)
    SELECT 1001, $1, 'child-' || value, 'file', $3::int, 'trashed', now(), now() FROM generate_series(1, $2::int) AS value
    RETURNING id
)
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size)
SELECT id, part_no, 9001, (SELECT COALESCE(max(message_id), 0) FROM (
    SELECT message_id FROM file_parts WHERE channel_id=9001
    UNION ALL SELECT message_id FROM remote_write_receipts WHERE channel_id=9001) used) + row_number() OVER (), 1, 1
FROM children, generate_series(1, $3::int) AS part_no`, root, files, parts)
	return root
}

func (f *purgeFixture) deleted() int {
	total := 0
	for _, call := range f.storage.deleteCallsSnapshot() {
		total += len(call)
	}
	return total
}

func TestCopyCompensatesPartialTelegramSuccess(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (channel_id,user_id,name,selected) VALUES (9001,1001,'storage',true)"); err != nil {
		t.Fatal(err)
	}
	sourceID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,mime_type,size,encryption,status,mod_time)
VALUES ($1,1001,'two-part.bin','file','application/octet-stream',8,false,'active',now())`, sourceID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
VALUES
($1,1,9001,41,4,4,repeat('a',64),decode(repeat('ab',32),'hex')),
($1,2,9001,42,4,4,repeat('b',64),decode(repeat('cd',32),'hex'))`, sourceID); err != nil {
		t.Fatal(err)
	}
	storage := &fileStorage{
		messages: map[int64][]byte{41: []byte("part"), 42: []byte("part")},
		nextID:   200, failCopyAt: 2,
	}
	catalogService := catalog.NewService(db.Pool, nil)
	channelService := channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100})
	service, err := NewService(db.Pool, catalogService, channelService, storage)
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	name := "rollback-copy.bin"
	if _, err := service.Copy(ctx, CopyInput{UserID: 1001, FileID: sourceID, Name: &name}); err == nil {
		t.Fatal("expected second Telegram copy to fail")
	}
	if got := storage.message(201); got != nil {
		t.Fatalf("compensated Telegram message survived: %q", got)
	}
	if got := storage.message(41); !bytes.Equal(got, []byte("part")) {
		t.Fatalf("source message was changed: %q", got)
	}
	var count int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM files WHERE user_id=1001 AND name='rollback-copy.bin'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("copy catalog row was published after failure: %d", count)
	}
}

func TestPurgeFolderClearsUploadSessionParent(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}
	folderID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,encryption,status,mod_time)
VALUES ($1,1001,'uploads','folder',false,'active',now())`, folderID); err != nil {
		t.Fatal(err)
	}
	uploadID := uuid.New()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO upload_sessions (id,user_id,parent_id,name,expected_size,mod_time,encryption,conflict_policy,part_size,state,expires_at,terminal_failure_code)
VALUES ($1,1001,$2,'pending.bin',1,now(),false,'fail',1,'aborted',now(),'upload_parent_unavailable')`, uploadID, folderID); err != nil {
		t.Fatal(err)
	}
	catalogService := catalog.NewService(db.Pool, nil)
	service, err := NewService(db.Pool, catalogService, channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100}), &fileStorage{})
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	if _, err := catalogService.Trash(ctx, 1001, folderID); err != nil {
		t.Fatal(err)
	}
	if err := service.Purge(ctx, 1001, folderID); err != nil {
		t.Fatalf("Purge() error = %v", err)
	}
	var parentID *uuid.UUID
	if err := db.Pool.QueryRow(ctx, "SELECT parent_id FROM upload_sessions WHERE id = $1", uploadID).Scan(&parentID); err != nil {
		t.Fatal(err)
	}
	if parentID != nil {
		t.Fatalf("upload session parent after purge = %s", *parentID)
	}
}

func insertStoredFile(t testing.TB, db *testpostgres.Database, name string, messageID int64) uuid.UUID {
	t.Helper()
	id := uuid.New()
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO files (id,user_id,name,kind,mime_type,size,hash_algorithm,hash_value,encryption,status,mod_time)
VALUES ($1,1001,$2,'file','application/octet-stream',4,'blake3',repeat('a',64),false,'active',now())`, id, name); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
INSERT INTO file_parts (file_id,part_no,channel_id,message_id,plain_size,stored_size,checksum,block_hashes)
VALUES ($1,1,9001,$2,4,4,repeat('b',64),decode(repeat('ab',32),'hex'))`, id, messageID); err != nil {
		t.Fatal(err)
	}
	return id
}

type fileStorage struct {
	mu          sync.Mutex
	messages    map[int64][]byte
	nextID      int64
	deleteErr   error
	copyCalls   int
	failCopyAt  int
	deleteCalls [][]int64
}

func (*fileStorage) Upload(context.Context, telegramstore.UploadRequest) (telegramstore.StoredPart, error) {
	return telegramstore.StoredPart{}, errors.New("not used")
}
func (s *fileStorage) OpenRange(_ context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, ok := s.messages[request.MessageID]
	if !ok {
		return nil, telegramstore.ErrMessageNotFound
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), payload...))), nil
}
func (s *fileStorage) DeleteMessages(_ context.Context, _ int64, _ int64, ids []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleteErr != nil {
		return s.deleteErr
	}
	s.deleteCalls = append(s.deleteCalls, append([]int64(nil), ids...))
	for _, id := range ids {
		delete(s.messages, id)
	}
	return nil
}
func (s *fileStorage) CopyPart(_ context.Context, _ int64, _ int64, sourceMessageID, destinationChannelID int64) (telegramstore.StoredPart, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, ok := s.messages[sourceMessageID]
	if !ok {
		return telegramstore.StoredPart{}, telegramstore.ErrMessageNotFound
	}
	s.copyCalls++
	if s.failCopyAt > 0 && s.copyCalls == s.failCopyAt {
		return telegramstore.StoredPart{}, errors.New("injected Telegram copy failure")
	}
	s.nextID++
	s.messages[s.nextID] = append([]byte(nil), payload...)
	return telegramstore.StoredPart{ChannelID: destinationChannelID, MessageID: s.nextID, Size: int64(len(payload))}, nil
}
func (*fileStorage) CreateChannel(context.Context, int64, string) (telegramstore.Channel, error) {
	return telegramstore.Channel{}, errors.New("not used")
}
func (*fileStorage) DeleteChannel(context.Context, int64, int64) error { return nil }
func (s *fileStorage) message(id int64) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.messages[id]...)
}

func (s *fileStorage) deleteCallsSnapshot() [][]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([][]int64, len(s.deleteCalls))
	for i, ids := range s.deleteCalls {
		result[i] = append([]int64(nil), ids...)
	}
	return result
}

func sliceLengths(values [][]int64) []int {
	lengths := make([]int, len(values))
	for i, value := range values {
		lengths[i] = len(value)
	}
	return lengths
}

type purgeQueryTracer struct {
	mu     sync.Mutex
	counts map[string]int
}

func (t *purgeQueryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	for _, name := range []string{"TryAdvisoryLocks", "LoadFileSubtrees", "DeleteFileCatalogRowsByIDs", "LockHierarchyAdmissions"} {
		if strings.Contains(data.SQL, "-- name: "+name) {
			t.mu.Lock()
			if t.counts == nil {
				t.counts = make(map[string]int)
			}
			t.counts[name]++
			t.mu.Unlock()
		}
	}
	return ctx
}

func (*purgeQueryTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (t *purgeQueryTracer) count(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.counts[name]
}

// seedBulkRows inserts event-emitting fixture rows under the bulk lane. The
// implicit single-statement transaction would otherwise hit the ordinary bound.
func seedBulkRows(t testing.TB, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SET LOCAL teldrive.event_bulk = 'on'"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func composeFileopsFixture(t testing.TB, s *Service) {
	t.Helper()
	if _, err := s.pool.Exec(context.Background(), "CREATE TABLE IF NOT EXISTS fileops_receipt_jobs(id bigint GENERATED ALWAYS AS IDENTITY,user_id bigint)"); err != nil {
		t.Fatal(err)
	}
	policy := lifecycle.NewService(s.pool, s.storage)
	if err := policy.BindReceiptEnqueuer(copyQueue{}); err != nil {
		t.Fatal(err)
	}
	if err := s.catalog.BindLifecycle(policy); err != nil {
		t.Fatal(err)
	}
	if err := s.BindLifecycle(policy); err != nil {
		t.Fatal(err)
	}
	ownFileopsFixtureParts(t, s)
}

// These tests explicitly create every synthetic remote object above. This fixture
// models their positive original receipts, never ownership of legacy production rows.
func ownFileopsFixtureParts(t testing.TB, s *Service) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `
WITH source_files AS (
 SELECT DISTINCT f.id FROM files f JOIN file_parts p ON p.file_id=f.id
 WHERE f.user_id=1001 AND NOT EXISTS(SELECT 1 FROM remote_write_receipts r
 WHERE r.channel_id=p.channel_id AND r.message_id=p.message_id)
), selected AS (SELECT id,gen_random_uuid() AS operation,gen_random_uuid() AS token FROM source_files)
INSERT INTO remote_write_receipts(id,row_kind,user_id,origin_kind,operation_id,result_file_id,destination_is_root,lease_token,lease_expires_at,state,published_at)
SELECT operation,'copy_operation',1001,'copy',operation,id,true,token,clock_timestamp()+interval '1 minute','bound',clock_timestamp() FROM selected`); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(ctx, `
INSERT INTO remote_write_receipts(id,row_kind,user_id,origin_kind,operation_id,result_file_id,part_no,channel_id,message_id,lease_token,lease_expires_at,state)
SELECT gen_random_uuid(),'message_attempt',1001,'copy',op.id,p.file_id,p.part_no,p.channel_id,p.message_id,op.lease_token,op.lease_expires_at,'bound'
FROM file_parts p JOIN files f ON f.id=p.file_id
JOIN remote_write_receipts op ON op.row_kind='copy_operation' AND op.user_id=f.user_id AND op.result_file_id=f.id
WHERE f.user_id=1001 AND NOT EXISTS(SELECT 1 FROM remote_write_receipts r WHERE r.channel_id=p.channel_id AND r.message_id=p.message_id)`); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}
