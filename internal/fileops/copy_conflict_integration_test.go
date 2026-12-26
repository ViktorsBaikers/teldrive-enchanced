//go:build integration

package fileops

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	fixture "github.com/tgdrive/teldrive/v2/internal/testutil/lifecycle"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestCopyConflictPolicies(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001)"); err != nil {
		t.Fatal(err)
	}

	sourceID := insertFolder(t, db, nil, "source")
	failConflictID := insertFolder(t, db, nil, "fail-target")
	renameConflictID := insertFolder(t, db, nil, "rename-target")
	replaceConflictID := insertFolder(t, db, nil, "replace-target")
	replaceChildID := insertFolder(t, db, &replaceConflictID, "replace-child")

	catalogService := catalog.NewService(db.Pool, nil)
	channelService := channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100})
	service, err := NewService(db.Pool, catalogService, channelService, &fileStorage{messages: map[int64][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)

	t.Run("fail", func(t *testing.T) {
		name := "fail-target"
		_, err := service.Copy(ctx, CopyInput{
			UserID: 1001, FileID: sourceID, Name: &name,
			ConflictPolicy: sqlcgen.NameConflictPolicyFail,
		})
		if !errors.Is(err, catalog.ErrConflict) {
			t.Fatalf("Copy() error = %v, want catalog.ErrConflict", err)
		}
		assertFileStatus(t, db, failConflictID, sqlcgen.FileStatusActive)
		assertActiveNameCount(t, db, "fail-target", 1)
	})

	t.Run("rename", func(t *testing.T) {
		name := "rename-target"
		copied, err := service.Copy(ctx, CopyInput{
			UserID: 1001, FileID: sourceID, Name: &name,
			ConflictPolicy: sqlcgen.NameConflictPolicyRename,
		})
		if err != nil {
			t.Fatalf("Copy() error = %v", err)
		}
		if copied.Name != "rename-target (1)" {
			t.Fatalf("renamed copy = %q", copied.Name)
		}
		assertFileStatus(t, db, renameConflictID, sqlcgen.FileStatusActive)
		assertActiveNameCount(t, db, "rename-target", 1)
		assertActiveNameCount(t, db, "rename-target (1)", 1)
	})

	t.Run("replace", func(t *testing.T) {
		name := "replace-target"
		copied, err := service.Copy(ctx, CopyInput{
			UserID: 1001, FileID: sourceID, Name: &name,
			ConflictPolicy: sqlcgen.NameConflictPolicyReplace,
		})
		if err != nil {
			t.Fatalf("Copy() error = %v", err)
		}
		if copied.Name != "replace-target" || copied.Status != sqlcgen.FileStatusActive {
			t.Fatalf("replacement copy = %#v", copied)
		}
		assertFileStatus(t, db, replaceConflictID, sqlcgen.FileStatusDeletionPending)
		assertFileStatus(t, db, replaceChildID, sqlcgen.FileStatusDeletionPending)
		assertActiveNameCount(t, db, "replace-target", 1)
	})
}

func TestCopyReplaceKeepsItsSource(t *testing.T) {
	for name, tc := range map[string]struct {
		during string // what happens to the source while its parts are copied
		sent   int
	}{
		"the source itself":                       {},
		"a folder with the source":                {},
		"a folder for a file":                     {},
		"the source, moved there in the meantime": {during: "UPDATE files SET parent_id=$2,name='copied.bin' WHERE id=$1", sent: 1},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCopyFixture(t)
			ctx := context.Background()
			in := f.input()
			in.ConflictPolicy = sqlcgen.NameConflictPolicyReplace
			switch name {
			case "the source itself":
				in.ParentID, in.Name = nil, nil
			case "a folder with the source":
				inner := insertFolder(t, &testpostgres.Database{Pool: f.pool}, &f.parent, "destination")
				in.FileID, in.ParentID, in.Name = inner, &f.ancestor, nil
			case "a folder for a file":
				target := "destination"
				in.ParentID, in.Name = &f.ancestor, &target
			}
			if tc.during != "" {
				barrier := fixture.NewBarrier(t, nil)
				f.storage.SetSendFaults(fixture.SendFaults{BeforeCopy: barrier})
				done := make(chan error, 1)
				go func() {
					err := barrier.Wait(ctx)
					if err == nil {
						_, err = f.pool.Exec(ctx, tc.during, f.source, f.parent)
					}
					barrier.Release()
					done <- err
				}()
				defer func() {
					if err := <-done; err != nil {
						t.Error(err)
					}
				}()
			}
			if _, err := f.service.Copy(ctx, in); !errors.Is(err, ErrCopyReplacesSource) {
				t.Fatalf("Copy() error = %v", err)
			}
			if got := f.storage.count(); got != tc.sent {
				t.Fatalf("refused copy sent %d parts, want %d", got, tc.sent)
			}
			var lost int
			if err := f.pool.QueryRow(ctx, "SELECT count(*) FROM files WHERE status<>'active'").Scan(&lost); err != nil || lost != 0 {
				t.Fatalf("refused copy removed %d entries: %v", lost, err)
			}
			f.noLoser(t)
		})
	}
}

func insertFolder(t testing.TB, db *testpostgres.Database, parentID *uuid.UUID, name string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if _, err := db.Pool.Exec(context.Background(), `
INSERT INTO files (id,user_id,parent_id,name,kind,encryption,status,mod_time)
VALUES ($1,1001,$2,$3,'folder',false,'active',now())`, id, parentID, name); err != nil {
		t.Fatal(err)
	}
	return id
}

func assertFileStatus(t testing.TB, db *testpostgres.Database, id uuid.UUID, want sqlcgen.FileStatus) {
	t.Helper()
	var status sqlcgen.FileStatus
	if err := db.Pool.QueryRow(context.Background(), "SELECT status FROM files WHERE id=$1", id).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != want {
		t.Fatalf("file %s status = %s, want %s", id, status, want)
	}
}

func assertActiveNameCount(t testing.TB, db *testpostgres.Database, name string, want int) {
	t.Helper()
	var count int
	if err := db.Pool.QueryRow(context.Background(), `
SELECT count(*) FROM files
WHERE user_id=1001 AND parent_id IS NULL AND name=$1 AND status='active'`, name).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("active name %q count = %d, want %d", name, count, want)
	}
}
