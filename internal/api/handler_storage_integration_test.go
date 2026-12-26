//go:build integration

package api

import (
	"context"
	"errors"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

type listingStorage struct {
	jobHandlerStorage
	telegramstore.DocumentMessageLister
}

func TestOneLibraryCheckAtATimePerUser(t *testing.T) {
	db := testpostgres.New(t)
	storage := listingStorage{}
	policy := lifecycle.NewService(db.Pool, storage)
	runtime, err := jobs.NewRuntime(db.Pool, storage, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := policy.BindReceiptEnqueuer(runtime); err != nil {
		t.Fatal(err)
	}
	handler := &Handler{Jobs: runtime}
	start := func(user int64) (*gen.Job, error) {
		response, err := handler.StartLibraryCheck(principal.WithIdentity(context.Background(), principal.Identity{UserID: user}))
		job, _ := response.(*gen.Job)
		return job, err
	}
	first, err := start(1001)
	if err != nil || first == nil || first.Type != jobs.LibraryCheckKind || first.Status != "available" {
		t.Fatalf("first check = %+v, %v", first, err)
	}
	var refused *Problem
	if _, err := start(1001); !errors.As(err, &refused) || refused.Status != 409 || refused.Code != "library_check_running" {
		t.Errorf("second check = %v, want 409/library_check_running", err)
	}
	if other, err := start(2002); err != nil || other == nil {
		t.Errorf("check of another user = %+v, %v", other, err)
	}
	if _, err := runtime.CreatePeriodicJob(context.Background(), jobs.PeriodicJobInput{ID: "own", Kind: jobs.LibraryCheckKind, Schedule: jobs.PeriodicSchedule{CronExpression: "@daily", CronTimezone: "UTC"}}); err == nil {
		t.Error("a library check got a schedule")
	}
	if _, err := db.Pool.Exec(context.Background(), "UPDATE river_job SET state='completed', finalized_at=now() WHERE kind=$1", jobs.LibraryCheckKind); err != nil {
		t.Fatal(err)
	}
	if again, err := start(1001); err != nil || again == nil {
		t.Errorf("check after the first ended = %+v, %v", again, err)
	}
}

func TestStorageAndChannelsTellTheFill(t *testing.T) {
	db := testpostgres.New(t)
	if _, err := db.Pool.Exec(context.Background(), `
WITH u AS (INSERT INTO users (user_id) VALUES (1001) RETURNING user_id),
c AS (INSERT INTO channels (channel_id,user_id,name,selected) SELECT 9001,user_id,'films',true FROM u RETURNING channel_id),
f AS (INSERT INTO files (user_id,name,kind,size,status,mod_time,deleted_at) SELECT user_id,'trashed','file',4,'trashed',now(),now() FROM u RETURNING id)
INSERT INTO file_parts (file_id,part_no,channel_id,message_id) SELECT id,1,channel_id,1 FROM f,c`); err != nil {
		t.Fatal(err)
	}
	handler := &Handler{Catalog: catalog.NewService(db.Pool, nil), Channels: channels.NewService(db.Pool, nil, channels.Config{PartLimit: 10, AutoCreate: true})}
	ctx := principal.WithIdentity(context.Background(), principal.Identity{UserID: 1001})
	listed, err := handler.ListChannels(ctx, gen.ListChannelsParams{Limit: gen.NewOptInt32(10)})
	if err != nil {
		t.Fatal(err)
	}
	if item := listed.(*gen.ListChannelsOK).Items[0]; item.UsedParts != 1 || item.PartLimit != 10 || !item.AutoCreate {
		t.Errorf("channel = %+v", item)
	}
	stats, err := handler.GetStorageStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if item := stats.(*gen.StorageDashboard).Channels[0]; item.PartCount != 0 || item.UsedParts != 1 || item.PartLimit != 10 || !item.AutoCreate {
		t.Errorf("storage channel = %+v", item)
	}
}
