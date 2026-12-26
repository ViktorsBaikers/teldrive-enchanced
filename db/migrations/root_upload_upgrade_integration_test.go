//go:build integration

package migrations_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/riverqueue/river"

	"github.com/tgdrive/teldrive/v2/internal/database"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	fixture "github.com/tgdrive/teldrive/v2/internal/testutil/lifecycle"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

// Version 2.0.20 leaves an unfinished upload into the root. A client takes over what is listed as
// open, and this session refuses everything, so it must not be listed.
func TestUnfinishedRootUploadOfUpstreamIsSentAgain(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "DROP SCHEMA teldrive CASCADE"); err != nil {
		t.Fatal(err)
	}
	sqlDB := stdlib.OpenDBFromPool(db.Pool)
	defer sqlDB.Close()
	upstreamSchema(t, ctx, sqlDB, "teldrive", 17)
	old, folder := uuid.New(), uuid.New()
	inFolder := uuid.New()
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{"INSERT INTO teldrive.users(user_id) VALUES (1)", nil},
		{"INSERT INTO teldrive.channels(channel_id,user_id,name,selected) VALUES (9001,1,'synthetic',true)", nil},
		{"INSERT INTO teldrive.files(id,user_id,name,kind,size,encryption,status,mod_time) VALUES ($1,1,'folder','folder',0,false,'active',now())", []any{folder}},
		{`INSERT INTO teldrive.upload_sessions(id,user_id,parent_id,name,expected_size,mod_time,part_size,state,expires_at) VALUES
 ($1,1,NULL,'film.mkv',8,now(),4,'open',now()+interval '1 day'),
 ($2,1,$3,'film.mkv',8,now(),4,'open',now()+interval '1 day')`, []any{old, inFolder, folder}},
		{"INSERT INTO teldrive.upload_parts(upload_id,part_no,channel_id,message_id,plain_size,stored_size,state) VALUES ($1,1,9001,7,4,4,'stored')", []any{old}},
	} {
		if _, err := sqlDB.ExecContext(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.Migrate(ctx, database.Config{URL: db.URL, Schema: "teldrive"}); err != nil {
		t.Fatal(err)
	}
	f := &restoredFixture{
		db:       &testpostgres.RestoreFixture{Pool: db.Pool, URL: db.URL},
		evidence: legacyEvidence{Key: "synthetic"},
		storage:  fixture.NewStorage(t, []fixture.ChannelScope{{ChannelID: 9001, Actors: []int64{1}}}),
	}
	if err := f.storage.Seed(fixture.Message{UserID: 1, ChannelID: 9001, MessageID: 7, Bytes: []byte("film"), Preserve: true}); err != nil {
		t.Fatal(err)
	}
	f.compose(t)

	listed := func(state *sqlcgen.UploadState) map[uuid.UUID]bool {
		t.Helper()
		sessions, err := f.uploads.List(ctx, uploads.ListInput{UserID: 1, State: state, Limit: 200})
		if err != nil {
			t.Fatal(err)
		}
		ids := map[uuid.UUID]bool{}
		for _, session := range sessions {
			ids[uuid.UUID(session.ID.Bytes)] = true
		}
		return ids
	}
	open := sqlcgen.UploadStateOpen
	if got := listed(&open); got[old] || !got[inFolder] {
		t.Fatalf("listed as open: root %v, folder %v; want only the one in the folder", got[old], got[inFolder])
	}
	if got := listed(nil); !got[old] || !got[inFolder] {
		t.Fatalf("listed without a state: %v, want both", got)
	}
	if stats, err := f.catalog.DriveStatistics(ctx, 1); err != nil || stats.OpenUploads != 1 {
		t.Fatalf("open uploads = %d %v, want 1", stats.OpenUploads, err)
	}

	id, _ := f.publish(t, nil, "film.mkv", []byte("filmfilm"))
	if id == old {
		t.Fatal("the old session was handed out again")
	}

	if _, err := db.Pool.Exec(ctx, "UPDATE teldrive.upload_sessions SET expires_at=now()-interval '1 day' WHERE id=$1", old); err != nil {
		t.Fatal(err)
	}
	worker := jobs.NewUploadCleanupWorker(db.Pool, f.policy)
	if err := worker.Work(ctx, &river.Job[jobs.UploadCleanupSweepArgs]{}); !errors.Is(err, jobs.ErrUploadCleanupIncomplete) {
		t.Fatalf("cleanup = %v, want the old upload reported", err)
	}
	var parts int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM teldrive.upload_parts p JOIN teldrive.upload_sessions s ON s.id=p.upload_id
WHERE s.id=$1 AND s.terminal_failure_code='upload_destination_unknown' AND p.state='stored' AND p.message_id=7`, old).Scan(&parts); err != nil || parts != 1 {
		t.Fatalf("recorded parts of the old upload: %d %v, want 1", parts, err)
	}
	if kept, ok := f.storage.Bytes(9001, 7); !ok || !bytes.Equal(kept, []byte("film")) {
		t.Fatal("the message of the old upload was deleted")
	}
}
