//go:build integration

package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/catalog"
	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/uploads"
)

type noTelegramLogin struct{ authn.TelegramLogin }

func TestListProblemsShowsEachUserTheirOwnOnly(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	const secret = "777:s3cr3t postgres://owner:s3cr3t@host/db"
	// The same faults for two users. A name starts with the ID of its user.
	for _, user := range []int64{1001, 2002} {
		for _, statement := range []string{
			`INSERT INTO users (user_id) VALUES ($1)`,
			`INSERT INTO channels (channel_id,user_id,name,selected,health) VALUES ($1+7,$1,$1||' films',true,'degraded')`,
			`INSERT INTO sessions (user_id,telegram_session,refresh_token_hash,expires_at) VALUES ($1,'x',sha256($1::text::bytea),now()+interval '2 days')`,
			`INSERT INTO bots (user_id,bot_id,username,token_ciphertext,enabled,last_error,provision_report) VALUES
				($1,$1+5,$1||'_gone','x',false,'verify bot: rpc error code 401: USER_DEACTIVATED: ` + secret + `',jsonb_build_object('at',now(),'jobId',71,
					'signIn',jsonb_build_object('state','failed','reason','account_deleted','error','USER_DEACTIVATED','at',now()))),
				($1,$1+6,$1||'_works','x',true,NULL,jsonb_build_object('at',now()))`,
			`WITH f AS (INSERT INTO files (user_id,name,kind,size,encryption,status,mod_time)
				SELECT $1,$1||' film '||n,'file',4,false,'active',now() FROM generate_series(1,3) n RETURNING id,name)
				INSERT INTO file_parts (file_id,part_no,channel_id,message_id,lost_at,lost_confirmed)
				SELECT id,1,$1+7,right(name,1)::int,CASE WHEN name LIKE '%3' THEN NULL ELSE now()-interval '1 hour' END,name NOT LIKE '%3' FROM f`,
			`INSERT INTO upload_sessions (user_id,name,expected_size,mod_time,part_size,state,terminal_failure_code,expires_at,created_at,updated_at) VALUES
				($1,$1||' failed',4,now(),4,'open','upload_destination_unknown',now()+interval '1 day',now(),now()),
				($1,$1||' expired',4,now(),4,'open',NULL,now()-interval '1 minute',now(),now()),
				($1,$1||' idle',4,now(),4,'open',NULL,now()+interval '1 day',now(),now()-interval '30 hours'),
				($1,$1||' moving',4,now(),4,'open',NULL,now()+interval '1 day',now(),now())`,
			`INSERT INTO river_job (kind,state,args,metadata,max_attempts,attempt,attempted_at,finalized_at,errors)
				SELECT 'teldrive_upload_batch','discarded','{}',jsonb_build_object('user_id',$1,'description',$1||' part '||n),3,3,now()-n*interval '1 minute',now()-n*interval '1 minute',
					ARRAY[jsonb_build_object('error','import source failed: not_found: ` + secret + `')] FROM generate_series(1,4) n`,
			`INSERT INTO river_job (kind,state,args,max_attempts,attempt,attempted_at,finalized_at,errors) VALUES
				('teldrive_upload_source','discarded',jsonb_build_object('user_id',$1),1,1,now(),now(),ARRAY[jsonb_build_object('error','` + secret + `')]),
				('teldrive_upload_source','discarded',jsonb_build_object('user_id',$1),1,1,now(),now(),ARRAY[jsonb_build_object('error','rpc error code 420: FLOOD_WAIT_9 (9)')]),
				('teldrive_upload_batch','retryable',jsonb_build_object('user_id',$1),3,1,now(),NULL,ARRAY[jsonb_build_object('error','import source failed: not_found: ` + secret + `')]),
				('teldrive_provision_bots','retryable',jsonb_build_object('user_id',$1),9,1,now(),NULL,ARRAY[jsonb_build_object('error','rpc error code 420: FLOOD_WAIT (9)')]),
				('teldrive_upload_source','completed',jsonb_build_object('user_id',$1),1,1,now(),now(),NULL)`,
			// The bot tells the end of these runs itself, or a later run has repaired it, or it is deleted.
			`INSERT INTO river_job (kind,state,args,metadata,max_attempts,attempt,attempted_at,finalized_at,scheduled_at,errors)
				SELECT 'teldrive_provision_bots',CASE WHEN n=5 THEN 'retryable' ELSE 'discarded' END::river_job_state,'{}',jsonb_build_object('user_id',$1,'bot_id',$1+n),9,1,
					now()-interval '1 minute',CASE WHEN n<>5 THEN now() END,now()+interval '1 hour',ARRAY[jsonb_build_object('error','bot provisioning failed: other')]
				FROM unnest(ARRAY[5,6,9]) n`,
		} {
			if _, err := db.Pool.Exec(ctx, strings.ReplaceAll(statement, "$1", "$1::bigint"), user); err != nil {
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
	auth, err := authn.NewService(db.Pool, cipher, noTelegramLogin{}, authn.Config{
		SigningKey: strings.Repeat("k", 32), Issuer: "test", AccessTokenTTL: time.Minute, RefreshTokenTTL: 30 * 24 * time.Hour, LoginFlowTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	storage := jobHandlerStorage{}
	policy := lifecycle.NewService(db.Pool, storage)
	runtime, err := jobs.NewRuntime(db.Pool, storage, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := policy.BindReceiptEnqueuer(runtime); err != nil {
		t.Fatal(err)
	}
	logger, journal := logging.WithJournal(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	handler := &Handler{
		Catalog: catalog.NewService(db.Pool, nil), Uploads: uploads.NewService(db.Pool), Auth: auth, Bots: botService,
		Channels: channels.NewService(db.Pool, nil, channels.Config{PartLimit: 1}), Jobs: runtime, Journal: journal,
	}
	logger.Error("http.request", "status", 503, "code", "own", "user_id", int64(1001), "ip", secret)
	logger.Error("http.request", "status", 503, "code", "other", "user_id", int64(2002))
	logger.Warn("telegram.rpc_retry_exhausted", "code", "own_bot", "client_id", int64(1006))
	logger.Warn("telegram.rpc_retry_exhausted", "code", "other_bot", "client_id", int64(2007))
	logger.Error("http.request", "status", 500, "code", "nobody", "error", secret)

	list := func(identity principal.Identity, limit int32) *gen.ProblemList {
		t.Helper()
		response, err := handler.ListProblems(principal.WithIdentity(ctx, identity), gen.ListProblemsParams{Limit: gen.NewOptInt32(limit)})
		if err != nil {
			t.Fatal(err)
		}
		found := response.(*gen.ProblemList)
		encoded, err := json.Marshal(found)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), "s3cr3t") {
			t.Fatalf("a private text is in the list: %s", encoded)
		}
		return found
	}
	index := func(found *gen.ProblemList) map[string]gen.Problem {
		t.Helper()
		problems, ids := map[string]gen.Problem{}, map[string]bool{}
		for i, item := range found.Items {
			problems[strings.TrimSpace(item.Event+" "+item.Code.Value)] = item
			if ids[item.ID] || i > 0 && item.LastAt.After(found.Items[i-1].LastAt) {
				t.Fatalf("double or out of order: %+v", item)
			}
			ids[item.ID] = true
		}
		return problems
	}

	own := list(principal.Identity{UserID: 1001}, 100)
	got := index(own)
	if bot := got["bot_off"]; bot.JobId.Value != "71" || !bot.OpenJobId.Set || !bot.NextTryAt.Value.After(time.Now()) {
		t.Errorf("the line of the bot does not name its runs: %+v", bot)
	}
	for name, want := range map[string]gen.Problem{
		"task_failed":                          {Count: 2},
		"import_failed":                        {Count: 4, Subject: gen.NewOptString("1001 part 1, 1001 part 2, 1001 part 3"), Reason: gen.NewOptString("not_found")},
		"import_retrying":                      {Count: 1, Reason: gen.NewOptString("not_found")},
		"task_retrying":                        {Count: 1, Reason: gen.NewOptString("rate_limited"), TelegramError: gen.NewOptString("FLOOD_WAIT")},
		"files_lost":                           {Count: 2, Subject: gen.NewOptString("1001 film 1")},
		"upload_failed":                        {Count: 1, Subject: gen.NewOptString("1001 failed"), Reason: gen.NewOptString("upload_destination_unknown")},
		"upload_expired":                       {Count: 1, Subject: gen.NewOptString("1001 expired")},
		"upload_idle":                          {Count: 1, Subject: gen.NewOptString("1001 idle")},
		"bot_off":                              {Count: 1, Subject: gen.NewOptString("1001_gone"), Reason: gen.NewOptString("account_deleted"), TelegramError: gen.NewOptString("USER_DEACTIVATED"), Advice: gen.NewOptBotAdvice(gen.BotAdviceRemove)},
		"channel_full":                         {Count: 1, Subject: gen.NewOptString("1001 films")},
		"channel_unreadable":                   {Count: 1, Subject: gen.NewOptString("1001 films")},
		"login_ending":                         {Count: 1},
		"http.request own":                     {Count: 1},
		"telegram.rpc_retry_exhausted own_bot": {Count: 1},
	} {
		item, ok := got[name]
		if !ok || item.Count != want.Count || item.Subject != want.Subject && name != "files_lost" || item.Reason != want.Reason || item.Advice != want.Advice {
			t.Errorf("%s = %+v, want %+v", name, item, want)
		}
		if want.TelegramError.Set && item.TelegramError != want.TelegramError {
			t.Errorf("%s has the Telegram error %v", name, item.TelegramError)
		}
		if item.Subject.Set && !strings.HasPrefix(item.Subject.Value, "1001") {
			t.Errorf("%s shows the name of another user: %v", name, item.Subject)
		}
		delete(got, name)
	}
	if len(got) != 0 {
		t.Errorf("not expected: %+v", got)
	}
	if short := list(principal.Identity{UserID: 1001}, 3); len(short.Items) != 3 || short.Total != own.Total {
		t.Errorf("limited list has %d of %d, want 3 of %d", len(short.Items), short.Total, own.Total)
	}

	limited := handler.Channels
	handler.Channels = channels.NewService(db.Pool, nil, channels.Config{PartLimit: 3, AutoCreate: true})
	automatic := index(list(principal.Identity{UserID: 1001}, 100))
	handler.Channels = limited
	if item := automatic["channel_nearly_full_auto"]; item.Severity != gen.ProblemSeverityWarning || item.Subject.Value != "1001 films" || item.ChannelId.Value != 1008 || automatic["channel_full"].Count != 0 {
		t.Errorf("a full channel that gets a successor by itself: %+v", automatic)
	}

	all := list(principal.Identity{UserID: 1001, Roles: []string{"owner"}}, 100)
	admin := index(all)
	var failedRuns int64 // of the other user, whose bots are not in this list
	for _, item := range all.Items {
		if item.Event == "task_failed" && item.Kind.Value == jobs.BotProvisionKind {
			failedRuns = item.Count
		}
	}
	if len(all.Items) != len(own.Items)+4 || failedRuns != 2 || admin["task_retrying"].Count != 3 || admin["files_lost"].Count != 2 || admin["http.request nobody"].Count != 1 {
		t.Errorf("an administrator sees %+v", admin)
	}

	// A line of the log names the upload, the file and the bot of the user who asks, nobody else's.
	logFaults := func(user int64) {
		var upload, file uuid.UUID
		if err := db.Pool.QueryRow(ctx, `SELECT (SELECT id FROM upload_sessions WHERE user_id=$1 AND name LIKE '%moving'),
			(SELECT id FROM files WHERE user_id=$1 AND name LIKE '%film 3')`, user).Scan(&upload, &file); err != nil {
			t.Fatal(err)
		}
		for _, line := range [][]any{
			{"code", "part", "upload_id", upload, "reason", "telegram_upload_failed", "telegram_error", "FILE_PARTS_INVALID"},
			{"code", "file", "file_id", file}, {"code", "bot", "bot_id", user + 6},
			{"code", "channel_unavailable", "upload_id", upload, "channel_id", user + 7},
		} {
			logger.Error("http.request", append(line, "status", 500, "user_id", user)...)
		}
	}
	names := map[string]string{"part": "1001 moving", "file": "1001 film 3", "bot": "1001_works", "channel_unavailable": "1001 films"}
	logFaults(1001)
	mine := index(list(principal.Identity{UserID: 1001}, 100))
	for code, want := range names {
		if got := mine["http.request "+code].Subject.Value; got != want {
			t.Errorf("the line of the %s names %q, want %q", code, got, want)
		}
	}
	if part := mine["http.request part"]; part.Kind.Value != "telegram_upload_failed" || part.TelegramError.Value != "FILE_PARTS_INVALID" {
		t.Errorf("the line of a failed part = %+v", part)
	}
	logFaults(2002) // the last line of each fault is now that of the other user
	admin = index(list(principal.Identity{UserID: 1001, Roles: []string{"owner"}}, 100))
	for code := range names {
		if item := admin["http.request "+code]; item.Count != 2 || item.Subject.Set {
			t.Errorf("an administrator sees the name of another user: %+v", item)
		}
	}
	for code, want := range names {
		if got := index(list(principal.Identity{UserID: 1001}, 100))["http.request "+code].Subject.Value; got != want {
			t.Errorf("after the fault of another user the line of the %s names %q, want %q", code, got, want)
		}
	}
	if _, err := handler.ListProblems(ctx, gen.ListProblemsParams{}); err == nil {
		t.Error("a request without a user got the list")
	}
}
