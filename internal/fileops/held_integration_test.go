//go:build integration

package fileops

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestTrashStaysUntilTheWorkersAreReleased(t *testing.T) {
	checkTrashStays(t, testpostgres.New(t))
}

func checkTrashStays(t *testing.T, db *testpostgres.Database) {
	ctx := t.Context()
	file := uuid.New()
	if _, err := db.Pool.Exec(ctx, `INSERT INTO users(user_id) VALUES (1001); INSERT INTO restore_hold(copied_at) VALUES (now());`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO files(id,user_id,name,kind,size,encryption,status,mod_time,deleted_at) VALUES ($1,1001,'a','file',0,false,'trashed',now(),now())", file); err != nil {
		t.Fatal(err)
	}
	service, err := NewService(db.Pool, catalog.NewService(db.Pool, nil), channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100}), &fileStorage{messages: map[int64][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	composeFileopsFixture(t, service)
	if err := service.QueuePurge(ctx, 1001, file); !errors.Is(err, lifecycle.ErrWorkersHeld) {
		t.Errorf("QueuePurge() = %v", err)
	}
	if _, err := service.CleanTrash(ctx, 1001); !errors.Is(err, lifecycle.ErrWorkersHeld) {
		t.Errorf("CleanTrash() = %v", err)
	}
	var status string
	if err := db.Pool.QueryRow(ctx, "SELECT status::text FROM files WHERE id = $1", file).Scan(&status); err != nil || status != "trashed" {
		t.Fatalf("status = %s, %v", status, err)
	}
	if _, err := db.Pool.Exec(ctx, "DELETE FROM restore_hold"); err != nil {
		t.Fatal(err)
	}
	if count, err := service.CleanTrash(ctx, 1001); err != nil || count != 1 {
		t.Fatalf("CleanTrash() after the release = %d, %v", count, err)
	}
}
