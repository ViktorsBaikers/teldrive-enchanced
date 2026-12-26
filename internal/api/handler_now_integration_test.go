//go:build integration

package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

func TestGetNowShowsEachUserWhatGoesOn(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	folders := map[int64]uuid.UUID{1001: uuid.New(), 2002: uuid.New()}
	// The same for two users. A name starts with the ID of its user.
	for user, folder := range folders {
		for _, statement := range []string{
			`INSERT INTO users (user_id) SELECT $1 WHERE $2 IS NOT NULL`,
			`INSERT INTO channels (channel_id,user_id,name,selected) SELECT $1+7,$1,$1||' films',true WHERE $2 IS NOT NULL`,
			`INSERT INTO bots (user_id,bot_id,token_ciphertext,enabled,retry_after)
				SELECT $1,$1+n,'x',n<>1,CASE n WHEN 2 THEN now()+interval '1 minute' WHEN 3 THEN now()-interval '1 minute' END
				FROM generate_series(1,5) n WHERE $2 IS NOT NULL`,
			`WITH top AS (INSERT INTO files (id,user_id,name,kind,encryption,status,mod_time) VALUES (gen_random_uuid(),$1,$1||' top','folder',false,'active',now()) RETURNING id)
				INSERT INTO files (id,user_id,parent_id,name,kind,encryption,status,mod_time) SELECT $2,$1,id,'in','folder',false,'active',now() FROM top`,
			`INSERT INTO upload_sessions (user_id,parent_id,name,expected_size,mod_time,part_size,state,terminal_failure_code,expires_at,created_at) VALUES
				($1,$2,$1||' sends',100,now(),4,'open',NULL,now()+interval '1 day',now()-interval '1 hour'),
				($1,NULL,$1||' waits',-1,now(),4,'open',NULL,now()+interval '1 day',now()),
				($1,NULL,$1||' failed',4,now(),4,'open','upload_destination_unknown',now()+interval '1 day',now()),
				($1,NULL,$1||' expired',4,now(),4,'open',NULL,now()-interval '1 minute',now())`,
			`INSERT INTO upload_parts (upload_id,part_no,channel_id,message_id,plain_size,stored_size,state,lease_token,lease_expires_at)
				SELECT s.id,n,$1+7,CASE WHEN n<3 THEN n END,30,CASE WHEN n<3 THEN 31 END,(CASE WHEN n<3 THEN 'stored' ELSE 'uploading' END)::upload_part_state,
					CASE WHEN n=3 THEN gen_random_uuid() END,CASE WHEN n=3 THEN now()+interval '1 minute' END
				FROM upload_sessions s, generate_series(1,3) n WHERE s.user_id=$1 AND s.name LIKE '%sends' AND $2 IS NOT NULL`,
		} {
			if _, err := db.Pool.Exec(ctx, strings.NewReplacer("$1", "$1::bigint", "$2", "$2::uuid").Replace(statement), user, folder); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	cipher, err := secureblob.New("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if err != nil {
		t.Fatal(err)
	}
	botService, err := bots.NewService(db.Pool, cipher, manualProvisionVerifier{})
	if err != nil {
		t.Fatal(err)
	}
	handler := &Handler{
		Catalog: catalog.NewService(db.Pool, nil), Uploads: uploads.NewService(db.Pool), Bots: botService,
		Channels:   channels.NewService(db.Pool, nil, channels.Config{PartLimit: 100, AutoCreate: true}),
		FloodWaits: func() map[int64]time.Time { return map[int64]time.Time{1001 + 4: time.Now().Add(time.Minute)} },
	}
	file, _ := streamTestFile(1000)
	file.Name, file.ParentID = "2002 film", pgtype.UUID{Bytes: folders[2002], Valid: true}
	stream := handler.streams.start(ctx, 2002, file.ID.Bytes, file, 10)
	handler.clients.put(2002, reportID(1), gen.ClientStatus{Host: "2002 nas", Files: []gen.WaitingFile{}}, time.Now().Add(-2*time.Minute))

	now := func(user int64) *gen.Now {
		t.Helper()
		response, err := handler.GetNow(principal.WithIdentity(ctx, principal.Identity{UserID: user}))
		if err != nil {
			t.Fatal(err)
		}
		found := response.(*gen.Now)
		encoded, err := json.Marshal(found)
		if err != nil {
			t.Fatal(err)
		}
		if other := map[int64]string{1001: "2002", 2002: "1001"}[user]; strings.Contains(string(encoded), `"`+other+" ") {
			t.Fatalf("user %d sees what belongs to %s: %s", user, other, encoded)
		}
		return found
	}
	first := now(1001)
	if len(first.Streams) != 0 || len(first.Clients) != 0 {
		t.Errorf("streams %+v and clients %+v of another user", first.Streams, first.Clients)
	}
	if first.Bots != (gen.NowBots{Working: 2, Waiting: 2, Disabled: 1}) {
		t.Errorf("bots = %+v", first.Bots)
	}
	if first.UploadsTotal != 2 || len(first.Uploads) != 2 {
		t.Fatalf("uploads = %+v", first.Uploads)
	}
	if sends := first.Uploads[0]; sends.Name != "1001 sends" || !sends.Active || sends.StoredBytes != 60 || sends.Size.Value != 100 || sends.ParentPath.Value != "/1001 top/in" || sends.IdleSince.Set {
		t.Errorf("first upload = %+v, want the one that moves", sends)
	}
	if waits := first.Uploads[1]; waits.Name != "1001 waits" || waits.Active || waits.Size.Set || waits.StoredBytes != 0 || waits.ParentPath.Value != "/" || !waits.IdleSince.Value.Equal(waits.StartedAt) {
		t.Errorf("second upload = %+v", waits)
	}
	if first.Channel.Value.Name != "1001 films" {
		t.Errorf("channel = %+v", first.Channel)
	}
	for deadline := time.Now().Add(10 * time.Second); !first.Channel.Value.Fill.Set; first = now(1001) {
		if time.Now().After(deadline) {
			t.Fatal("the parts of the channel are never counted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if fill := first.Channel.Value.Fill.Value; fill.UsedParts != 2 || fill.PartLimit != 100 || !fill.AutoCreate {
		t.Errorf("fill = %+v", fill)
	}

	second := now(2002)
	if len(second.Streams) != 1 || second.Streams[0].ParentPath.Value != "/2002 top/in" || second.Streams[0].Position != 10 {
		t.Errorf("streams = %+v", second.Streams)
	}
	if len(second.Clients) != 1 || !second.Clients[0].Silent {
		t.Errorf("clients = %+v, want one that is silent", second.Clients)
	}
	stream.end()
	if ended := now(2002); len(ended.Streams) != 0 {
		t.Errorf("streams = %+v after the end", ended.Streams)
	}
}
