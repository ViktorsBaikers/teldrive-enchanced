//go:build integration

package jobs_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/jobs"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

type provisionVerifier struct{}

func (provisionVerifier) Verify(_ context.Context, token string) (bots.Identity, error) {
	id, err := bots.TokenBotID(token)
	return bots.Identity{ID: id, Username: fmt.Sprintf("bot%d", id)}, err
}

type provisionInviter struct {
	err    error
	mu     sync.Mutex
	calls  map[string]int
	during func()
}

func (i *provisionInviter) InviteBot(_ context.Context, _ int64, bot telegramstore.ChannelBot, channelIDs []int64) (map[int64]error, error) {
	answers := make(map[int64]error, len(channelIDs))
	for _, channelID := range channelIDs {
		i.mu.Lock()
		i.calls[bot.Username]++
		i.mu.Unlock()
		if i.during != nil {
			i.during()
		}
		answers[channelID] = nil
		if bot.Username == "bot777" {
			answers[channelID] = i.err
		}
	}
	return answers, nil
}

func TestBotProvisionFailuresAndRetries(t *testing.T) {
	for _, fresh := range []bool{false, true} {
		t.Run(fmt.Sprintf("fresh=%v", fresh), func(t *testing.T) {
			db := testpostgres.New(t)
			ctx := context.Background()
			if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001); INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9001, 'storage')"); err != nil {
				t.Fatal(err)
			}
			cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			svc, err := bots.NewService(db.Pool, cipher, provisionVerifier{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := svc.InsertPending(ctx, 1001, []string{"777:secret", "778:secret"}); err != nil {
				t.Fatal(err)
			}
			inviter := &provisionInviter{err: errors.New("invite failed"), calls: map[string]int{}}
			if fresh {
				inviter.err = &tgerr.Error{Code: 406, Type: "FRESH_CHANGE_ADMINS_FORBIDDEN"}
			}
			worker := jobs.NewBotProvisionWorker(db.Pool, svc, inviter)
			job := &river.Job[jobs.BotProvisionArgs]{JobRow: &rivertype.JobRow{CreatedAt: time.Now()}, Args: jobs.BotProvisionArgs{UserID: 1001, BotIDs: []int64{777, 778}}}
			err = worker.Work(ctx, job)
			var snooze *river.JobSnoozeError
			if err == nil || errors.As(err, &snooze) != fresh {
				t.Fatalf("Work() = %v", err)
			}
			if fresh && snooze.Duration != time.Hour {
				t.Fatalf("fresh admin retry delay = %v, want one hour", snooze.Duration)
			}
			if inviter.calls["bot778"] != 1 {
				t.Fatal("later bot was not attempted")
			}
			var enabled bool
			if err := db.Pool.QueryRow(ctx, "SELECT enabled FROM bots WHERE bot_id=777").Scan(&enabled); err != nil || enabled {
				t.Fatalf("failed bot enabled=%v, err=%v", enabled, err)
			}
			if fresh {
				job.CreatedAt = time.Now().Add(-47*time.Hour - 30*time.Minute)
				err = worker.Work(ctx, job)
				if !errors.As(err, &snooze) || snooze.Duration > 30*time.Minute || snooze.Duration < 29*time.Minute {
					t.Fatalf("retry exceeds remaining restriction window: %v", err)
				}
				job.CreatedAt = time.Now().Add(-49 * time.Hour)
				err = worker.Work(ctx, job)
				if err == nil || errors.As(err, &snooze) {
					t.Fatalf("expired restriction: %v", err)
				}
			}
			if _, err := db.Pool.Exec(ctx, "UPDATE bots SET session='of the old token'"); err != nil {
				t.Fatal(err)
			}
			rows, err := svc.InsertPending(ctx, 1001, []string{"777:replacement", "778:secret"})
			if err != nil || len(rows) != 1 || rows[0].BotID != 777 || rows[0].Session != nil {
				t.Fatalf("requeue rows=%v, err=%v", rows, err)
			}
			inviter.err = nil
			if err := worker.Work(ctx, job); err != nil {
				t.Fatal(err)
			}
			if inviter.calls["bot778"] != 1 {
				t.Fatal("retry invited already enabled bot")
			}
			if err := db.Pool.QueryRow(ctx, "SELECT enabled FROM bots WHERE bot_id=777").Scan(&enabled); err != nil || !enabled {
				t.Fatalf("recovered bot enabled=%v, err=%v", enabled, err)
			}
		})
	}
}

// failingVerifier answers for the token, like Telegram.
type failingVerifier struct {
	provisionVerifier
	err error
}

func (v *failingVerifier) Verify(ctx context.Context, token string) (bots.Identity, error) {
	if v.err != nil {
		return bots.Identity{}, v.err
	}
	return v.provisionVerifier.Verify(ctx, token)
}

func TestFailedReprovisionStopsAWorkingBotOnlyForItsToken(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001); INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9001, 'storage')"); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	verifier := &failingVerifier{}
	svc, err := bots.NewService(db.Pool, cipher, verifier)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.InsertPending(ctx, 1001, []string{"777:secret"}); err != nil {
		t.Fatal(err)
	}
	inviter := &provisionInviter{calls: map[string]int{}}
	worker := jobs.NewBotProvisionWorker(db.Pool, svc, inviter)
	job := &river.Job[jobs.BotProvisionArgs]{JobRow: &rivertype.JobRow{CreatedAt: time.Now()}, Args: jobs.BotProvisionArgs{UserID: 1001, BotIDs: []int64{777}, Force: true}}
	if err := worker.Work(ctx, job); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name           string
		verify, invite error
		enabled        bool
	}{
		{"flood wait of the bot", &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 30}, nil, true},
		{"no connection", context.DeadlineExceeded, nil, true},
		{"server error", &tgerr.Error{Code: 500, Type: "INTERNAL"}, nil, true},
		{"flood wait of the owner", nil, &tgerr.Error{Code: 420, Type: "FLOOD_WAIT", Argument: 30}, true},
		{"account of the owner is gone", nil, &tgerr.Error{Code: 401, Type: "USER_DEACTIVATED"}, true},
		{"token revoked", &tgerr.Error{Code: 400, Type: "ACCESS_TOKEN_EXPIRED"}, nil, false},
	} {
		verifier.err, inviter.err = test.verify, test.invite
		job.CreatedAt = time.Now() // a run of its own
		if err := worker.Work(ctx, job); err == nil || strings.Contains(err.Error(), "777") {
			t.Errorf("%s: Work() = %v, want an error without the bot", test.name, err)
		}
		row, err := svc.Get(ctx, 1001, 777)
		if err != nil || row.Enabled != test.enabled || !row.LastError.Valid {
			t.Errorf("%s: bot = %+v, %v; want enabled %t and the reason", test.name, row, err, test.enabled)
		}
	}
}

// What a page tells between the runs comes from one answer, also when Telegram refused the bot before.
func TestLastFailureOfABotIsOneAnswer(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001); INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9001, 'storage')"); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	verifier := &failingVerifier{}
	svc, err := bots.NewService(db.Pool, cipher, verifier)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.InsertPending(ctx, 1001, []string{"777:secret"}); err != nil {
		t.Fatal(err)
	}
	inviter := &provisionInviter{calls: map[string]int{}}
	worker := jobs.NewBotProvisionWorker(db.Pool, svc, inviter)
	refused := &tgerr.Error{Code: 400, Message: "BOT_GROUPS_BLOCKED", Type: "BOT_GROUPS_BLOCKED"}
	for i, step := range []struct {
		name            string
		verify, invite  error
		during          bool
		reason, code    string
		advice          bots.Advice
		taskText        string
		snoozed, worked bool
	}{
		{name: "refused for groups", invite: refused, reason: "groups_blocked", code: "BOT_GROUPS_BLOCKED", advice: bots.AdviceAllowGroups, taskText: "bot provisioning failed: groups_blocked: BOT_GROUPS_BLOCKED"},
		{name: "unknown error", verify: errors.New("strange 777:secret"), reason: "other", advice: bots.AdviceTryAgain, taskText: "bot provisioning failed: other: upstream *"},
		{name: "new sign-in", invite: &tgerr.Error{Code: 406, Message: "FRESH_CHANGE_ADMINS_FORBIDDEN", Type: "FRESH_CHANGE_ADMINS_FORBIDDEN"}, snoozed: true, reason: "admin_change_too_early", code: "FRESH_CHANGE_ADMINS_FORBIDDEN", advice: bots.AdviceWait},
		{name: "a channel came in between", during: true, reason: "other", advice: bots.AdviceTryAgain, taskText: "bot provisioning failed: other: upstream *"},
		{name: "success", worked: true},
	} {
		job := &river.Job[jobs.BotProvisionArgs]{JobRow: &rivertype.JobRow{ID: int64(70 + i), CreatedAt: time.Now()}, Args: jobs.BotProvisionArgs{UserID: 1001, BotIDs: []int64{777}, Force: true}}
		verifier.err, inviter.err, inviter.during = step.verify, step.invite, nil
		if step.during {
			inviter.during = func() {
				if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9002, 'new')"); err != nil {
					t.Error(err)
				}
			}
		}
		workErr := worker.Work(ctx, job)
		if snoozed := errors.As(workErr, new(*river.JobSnoozeError)); (workErr == nil) != step.worked || snoozed != step.snoozed {
			t.Fatalf("%s: Work() = %v", step.name, workErr)
		}
		if step.taskText != "" && (!strings.HasPrefix(workErr.Error(), step.taskText) || strings.Contains(workErr.Error(), "777")) {
			t.Errorf("%s: the task says %q, want %q", step.name, workErr, step.taskText)
		}
		row, err := svc.Get(ctx, 1001, 777)
		if err != nil {
			t.Fatal(err)
		}
		channels, err := svc.Channels(ctx, 1001)
		if err != nil {
			t.Fatal(err)
		}
		last := bots.LastFailure(row, bots.Report(row, channels), time.Now())
		if string(last.Reason) != step.reason || last.Error != step.code || last.Advice != step.advice || row.Enabled != step.worked {
			t.Errorf("%s: %+v, enabled %t; want %s %s %q", step.name, last, row.Enabled, step.reason, step.code, step.advice)
		}
		if wantJob := job.ID; !step.worked && !step.during && last.JobID != wantJob {
			t.Errorf("%s: task %d, want %d", step.name, last.JobID, wantJob)
		}
	}
}

// A single run must bring back a bot that the server switched off, and tell what it found out.
func TestSingleRunBringsBackASwitchedOffBotAndKeepsTheAnswers(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001); INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9001, 'storage'), (1001, 9002, 'more')"); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	verifier := &failingVerifier{}
	svc, err := bots.NewService(db.Pool, cipher, verifier)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.InsertPending(ctx, 1001, []string{"777:secret"}); err != nil {
		t.Fatal(err)
	}
	inviter := &provisionInviter{calls: map[string]int{}}
	worker := jobs.NewBotProvisionWorker(db.Pool, svc, inviter)
	job := &river.Job[jobs.BotProvisionArgs]{JobRow: &rivertype.JobRow{CreatedAt: time.Now()}, Args: jobs.BotProvisionArgs{UserID: 1001, BotIDs: []int64{777}, Force: true}}
	state := func() (*sqlcgen.Bot, bots.ProvisionReport) {
		t.Helper()
		row, err := svc.Get(ctx, 1001, 777)
		if err != nil {
			t.Fatal(err)
		}
		channels, err := svc.Channels(ctx, 1001)
		if err != nil {
			t.Fatal(err)
		}
		return row, bots.Report(row, channels)
	}

	inviter.err = &tgerr.Error{Code: 400, Message: "BOT_GROUPS_BLOCKED", Type: "BOT_GROUPS_BLOCKED"}
	if err := worker.Work(ctx, job); err == nil {
		t.Fatal("a refused bot is no error")
	}
	if row, report := state(); row.Enabled || report.Failed() != 2 || report.Channels[9001].State != bots.ChannelRefused || report.At.IsZero() {
		t.Fatalf("after the refusal: enabled %t, report %+v", row.Enabled, report)
	}
	inviter.err = nil
	if err := worker.Work(ctx, job); err != nil {
		t.Fatal(err)
	}
	verifier.err = &tgerr.Error{Code: 400, Message: "ACCESS_TOKEN_EXPIRED", Type: "ACCESS_TOKEN_EXPIRED"}
	if err := worker.Work(ctx, job); err == nil {
		t.Fatal("a rejected token is no error")
	}
	if row, report := state(); row.Enabled || !bots.WasOn(row) || report.Failed() != 0 || len(report.Channels) != 2 {
		t.Fatalf("after the rejected token: enabled %t, report %+v; want it off and the channels kept", row.Enabled, report)
	}
	verifier.err = nil
	if err := worker.Work(ctx, job); err != nil {
		t.Fatal(err)
	}
	if row, report := state(); !row.Enabled || row.LastError.Valid || report.Failed() != 0 {
		t.Fatalf("after the successful run: enabled %t, error %q, report %+v", row.Enabled, row.LastError.String, report)
	}
}

func TestBotReprovisionRepairsEnabledLegacyBot(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001); INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9001, 'storage')"); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := bots.NewService(db.Pool, cipher, provisionVerifier{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.InsertPending(ctx, 1001, []string{"777:secret"}); err != nil {
		t.Fatal(err)
	}
	// Legacy migration imports enabled bots without usernames.
	if _, err := db.Pool.Exec(ctx, "UPDATE bots SET enabled=true, username=NULL WHERE bot_id=777"); err != nil {
		t.Fatal(err)
	}
	inviter := &provisionInviter{calls: map[string]int{}}
	worker := jobs.NewBotProvisionWorker(db.Pool, svc, inviter)
	job := &river.Job[jobs.BotProvisionArgs]{JobRow: &rivertype.JobRow{CreatedAt: time.Now()}, Args: jobs.BotProvisionArgs{UserID: 1001, BotIDs: []int64{777}}}
	if err := worker.Work(ctx, job); err != nil {
		t.Fatal(err)
	}
	if len(inviter.calls) != 0 {
		t.Fatal("ordinary provisioning should skip an enabled bot")
	}
	job.Args.Force = true
	if err := worker.Work(ctx, job); err != nil {
		t.Fatal(err)
	}
	if inviter.calls["bot777"] != 1 {
		t.Fatalf("manual provisioning invitations = %v", inviter.calls)
	}
	row, err := svc.Get(ctx, 1001, 777)
	if err != nil || !row.Enabled || row.Username.String != "bot777" {
		t.Fatalf("repaired bot=%v, err=%v", row, err)
	}
	job.Args.UserID = 2002
	if err := worker.Work(ctx, job); err == nil {
		t.Fatal("another user's bot must not be provisioned")
	}
	if inviter.calls["bot777"] != 1 {
		t.Fatal("manual provisioning crossed user ownership boundary")
	}
}

// A bot that is enabled may get an upload to every channel, so it must be in all of them.
func TestBotStaysOffWhenAChannelAppearsWhileItIsAdded(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id) VALUES (1001); INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9001, 'storage')"); err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := bots.NewService(db.Pool, cipher, provisionVerifier{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.InsertPending(ctx, 1001, []string{"778:secret"}); err != nil {
		t.Fatal(err)
	}
	inviter := &provisionInviter{calls: map[string]int{}}
	inviter.during = func() {
		inviter.during = nil
		if _, err := db.Pool.Exec(ctx, "INSERT INTO channels (user_id, channel_id, name) VALUES (1001, 9002, 'new')"); err != nil {
			t.Error(err)
		}
	}
	worker := jobs.NewBotProvisionWorker(db.Pool, svc, inviter)
	job := &river.Job[jobs.BotProvisionArgs]{JobRow: &rivertype.JobRow{CreatedAt: time.Now()}, Args: jobs.BotProvisionArgs{UserID: 1001, BotIDs: []int64{778}}}
	if err := worker.Work(ctx, job); !errors.Is(err, bots.ErrChannelsChanged) {
		t.Fatalf("Work() = %v, want ErrChannelsChanged", err)
	}
	if row, err := svc.Get(ctx, 1001, 778); err != nil || row.Enabled {
		t.Fatalf("bot = %+v, %v; it is enabled without being in the new channel", row, err)
	}
	if err := worker.Work(ctx, job); err != nil || inviter.calls["bot778"] != 2 {
		t.Fatalf("second Work() = %v after %d invitations, want 2: the new channel only", err, inviter.calls["bot778"])
	}
	if row, err := svc.Get(ctx, 1001, 778); err != nil || !row.Enabled {
		t.Fatalf("bot = %+v, %v; want it enabled", row, err)
	}
}
