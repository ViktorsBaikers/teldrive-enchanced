package jobs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

// provisionTelegram counts the requests that a run of all bots costs.
type provisionTelegram struct {
	mu       sync.Mutex
	requests map[string]int
	lookups  map[int64]int  // of each channel
	signedIn map[int64]bool // bots with a saved session
	admins   map[int64]map[int64]bool
	gone     map[int64]bool
	refuse   func(method string, channelID, botID int64) error
}

func (p *provisionTelegram) count(method string, channelID, botID int64) error {
	p.requests[method]++
	if method == "channel" {
		p.lookups[channelID]++
	}
	if p.refuse != nil {
		return p.refuse(method, channelID, botID)
	}
	return nil
}

func (p *provisionTelegram) Verify(_ context.Context, token string) (bots.Identity, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id, err := bots.TokenBotID(token)
	return bots.Identity{ID: id, Username: fmt.Sprintf("bot%d", id)}, errors.Join(err, p.count("login", 0, id))
}

func (p *provisionTelegram) VerifyHealth(_ context.Context, bot *sqlcgen.Bot) (bots.Identity, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.signedIn[bot.BotID] {
		if err := p.count("login", 0, bot.BotID); err != nil {
			return bots.Identity{}, err
		}
		p.signedIn[bot.BotID] = true
	}
	return bots.Identity{ID: bot.BotID, Username: fmt.Sprintf("bot%d", bot.BotID)}, nil
}

func (p *provisionTelegram) Run(ctx context.Context, _ int64, _ telegramstore.Operation, fn func(context.Context, *tg.Client) error) error {
	return fn(ctx, tg.NewClient(p))
}

func (p *provisionTelegram) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	user := func(id int64) *tg.User {
		bot := &tg.User{ID: id, Bot: true, Username: fmt.Sprintf("bot%d", id)}
		bot.SetAccessHash(id + 1)
		return bot
	}
	missing := func(id int64) error {
		if p.gone[id] {
			return tgerr.New(400, "CHANNEL_INVALID")
		}
		return nil
	}
	switch request := input.(type) {
	case *tg.ChannelsGetChannelsRequest:
		id := request.ID[0].(*tg.InputChannel).ChannelID
		if err := cmpErr(p.count("channel", id, 0), missing(id)); err != nil {
			return err
		}
		output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: id, AccessHash: id + 1, Broadcast: true}}}
	case *tg.ChannelsGetParticipantsRequest:
		id := request.Channel.(*tg.InputChannel).ChannelID
		if err := cmpErr(p.count("admins", id, 0), missing(id)); err != nil {
			return err
		}
		list := &tg.ChannelsChannelParticipants{}
		for _, bot := range slices.Sorted(maps.Keys(p.admins[id])) {
			list.Users = append(list.Users, user(bot))
		}
		output.(*tg.ChannelsChannelParticipantsBox).ChannelParticipants = list
	case *tg.ContactsResolveUsernameRequest:
		var id int64
		if _, err := fmt.Sscanf(request.Username, "bot%d", &id); err != nil {
			return err
		}
		if err := p.count("name", 0, id); err != nil {
			return err
		}
		*output.(*tg.ContactsResolvedPeer) = tg.ContactsResolvedPeer{Users: []tg.UserClass{user(id)}}
	case *tg.ChannelsEditAdminRequest:
		id, bot := request.Channel.(*tg.InputChannel).ChannelID, request.UserID.(*tg.InputUser)
		if bot.AccessHash != bot.UserID+1 {
			return tgerr.New(400, "USER_ID_INVALID")
		}
		if err := cmpErr(p.count("admin", id, bot.UserID), missing(id)); err != nil {
			return err
		}
		if p.admins[id] == nil {
			p.admins[id] = map[int64]bool{}
		}
		p.admins[id][bot.UserID] = true
		output.(*tg.UpdatesBox).Updates = &tg.Updates{}
	default:
		return fmt.Errorf("unexpected request %T", input)
	}
	return nil
}

func cmpErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

var provisionChannels = []int64{9001, 9002, 9003}

// provisionRun is the job of one bot with its row in the database.
type provisionRun struct {
	row      *sqlcgen.Bot
	job      *river.Job[BotProvisionArgs]
	next     time.Time
	done     bool
	attempts int
	snoozes  int
}

type provisionRuns struct {
	t        *testing.T
	telegram *provisionTelegram
	storage  *telegramstore.GotdStorage
	cipher   *secureblob.Cipher
	runs     []*provisionRun
}

func newProvisionRuns(t *testing.T, telegram *provisionTelegram, count int) *provisionRuns {
	t.Helper()
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	r := &provisionRuns{t: t, telegram: telegram, cipher: cipher}
	telegram.requests, telegram.lookups, telegram.admins = map[string]int{}, map[int64]int{}, map[int64]map[int64]bool{}
	if telegram.signedIn == nil {
		telegram.signedIn = map[int64]bool{}
	}
	r.restart()
	now := time.Now()
	for i := range count {
		id := int64(700 + i)
		token, err := cipher.Seal("bot-token", fmt.Appendf(nil, "%d:secret", id))
		if err != nil {
			t.Fatal(err)
		}
		r.runs = append(r.runs, &provisionRun{
			row: &sqlcgen.Bot{UserID: 1001, BotID: id, TokenCiphertext: token, CreatedAt: pgtype.Timestamptz{Time: now.Add(-time.Hour), Valid: true}},
			job: &river.Job[BotProvisionArgs]{
				JobRow: &rivertype.JobRow{ID: id, CreatedAt: now, Attempt: 1, MaxAttempts: BotProvisionArgs{}.InsertOpts().MaxAttempts},
				Args:   BotProvisionArgs{UserID: 1001, BotIDs: []int64{id}, Force: true},
			},
			next: now,
		})
	}
	return r
}

// restart forgets what only the process knew.
func (r *provisionRuns) restart() {
	r.storage = telegramstore.NewGotdStorage(r.telegram, cache.NewMemoryCache(1<<20))
}

var provisionReportText = regexp.MustCompile(`'(\\x[0-9a-f]+|\[\{.*\}\])'`)

func (r *provisionRuns) worker(run *provisionRun) *BotProvisionWorker {
	var channels []any
	for _, id := range provisionChannels {
		channels = append(channels, &sqlcgen.Channel{UserID: 1001, ChannelID: id})
	}
	pool := onepool.New(r.t, map[string]any{
		"ListChannels": channels, "GetBot": run.row,
		"ActivateBot": func(string) any {
			run.row.Enabled = true
			return run.row
		},
		"RecordBotProvision": func(query string) any {
			text := []byte(provisionReportText.FindStringSubmatch(query)[1])
			if encoded, ok := bytes.CutPrefix(text, []byte(`\x`)); ok {
				text, _ = hex.DecodeString(string(encoded))
			}
			var records []struct{ Report bots.ProvisionReport }
			var stored bots.ProvisionReport
			if err := json.Unmarshal(text, &records); err != nil {
				return err
			}
			if run.row.ProvisionReport != nil {
				if err := json.Unmarshal(run.row.ProvisionReport, &stored); err != nil {
					return err
				}
			}
			merged := maps.Clone(stored.Channels)
			if merged == nil {
				merged = map[int64]bots.ChannelResult{}
			}
			maps.Copy(merged, records[0].Report.Channels)
			records[0].Report.Channels = merged
			run.row.ProvisionReport, _ = json.Marshal(records[0].Report)
			return nil
		},
		"MarkBotProvisionFailure": func(query string) any {
			run.row.LastError = pgtype.Text{String: query, Valid: true}
			return nil
		},
	})
	service, err := bots.NewService(pool, r.cipher, r.telegram)
	if err != nil {
		r.t.Fatal(err)
	}
	return NewBotProvisionWorker(pool, service, r.storage)
}

// attempt does what River does with the answer of the worker.
func (r *provisionRuns) attempt(ctx context.Context, run *provisionRun) error {
	run.attempts++
	err := r.worker(run).Work(ctx, run.job)
	var snooze *river.JobSnoozeError
	switch {
	case err == nil:
		run.done = true
	case errors.As(err, &snooze):
		run.snoozes++
		run.next = time.Now().Add(snooze.Duration)
	case run.job.Attempt == run.job.MaxAttempts:
		run.done = true
	default:
		run.next = (&river.DefaultClientRetryPolicy{}).NextRetry(run.job.JobRow)
		run.job.Errors = append(run.job.Errors, rivertype.AttemptError{Error: err.Error()})
		run.job.Attempt++
	}
	return err
}

func (r *provisionRuns) finish() {
	for {
		var next *provisionRun
		for _, run := range r.runs {
			if !run.done && (next == nil || run.next.Before(next.next)) {
				next = run
			}
		}
		if next == nil {
			return
		}
		time.Sleep(time.Until(next.next))
		_ = r.attempt(r.t.Context(), next)
	}
}

func (r *provisionRuns) expect(want map[string]int) {
	r.t.Helper()
	r.t.Logf("requests: %v", r.telegram.requests)
	if !maps.Equal(r.telegram.requests, want) {
		r.t.Errorf("requests = %v, want %v", r.telegram.requests, want)
	}
}

// expectLookupsOfTheGone takes the lookups of channels out of the requests: the waits of River are random.
func (r *provisionRuns) expectLookupsOfTheGone(channelID int64) {
	r.t.Helper()
	r.t.Logf("lookups of channels: %v", r.telegram.lookups)
	if lookups := r.telegram.lookups[channelID]; lookups < 3 || lookups > 6 {
		r.t.Errorf("%d lookups of the gone channel, want 3 to 6 for all bots", lookups)
	}
	delete(r.telegram.requests, "channel")
}

func (r *provisionRuns) results(run *provisionRun) map[int64]bots.ChannelResult {
	var report bots.ProvisionReport
	if err := json.Unmarshal(run.row.ProvisionReport, &report); err != nil {
		r.t.Fatal(err)
	}
	return report.Channels
}

// Telegram punishes logins by token and lookups of names with waits of hours.
func TestProvisionOfAllBotsCostsFewRequests(t *testing.T) {
	const count = 48
	signedIn := func() map[int64]bool {
		sessions := map[int64]bool{}
		for i := range count {
			sessions[int64(700+i)] = true
		}
		return sessions
	}
	t.Run("new bots", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newProvisionRuns(t, &provisionTelegram{}, count)
			r.finish()
			r.expect(map[string]int{"login": count, "name": count, "channel": 3, "admins": 1, "admin": 3 * count})
		})
	})
	t.Run("bots at work", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newProvisionRuns(t, &provisionTelegram{signedIn: signedIn()}, count)
			for _, channel := range provisionChannels {
				r.telegram.admins[channel] = signedIn()
			}
			r.finish()
			r.expect(map[string]int{"channel": 3, "admins": 1, "admin": 3 * count})
		})
	})
	t.Run("one channel gone", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newProvisionRuns(t, &provisionTelegram{gone: map[int64]bool{9002: true}}, count)
			r.finish()
			// The gone channel is looked up again after about 17 and 98 seconds, once for all bots.
			r.expectLookupsOfTheGone(9002)
			r.expect(map[string]int{"login": count, "name": count, "admins": 1, "admin": 2 * count})
			for _, run := range r.runs {
				if result := r.results(run)[9002]; !run.row.Enabled || run.attempts != goneAttempts || result.Error != "CHANNEL_INVALID" {
					t.Fatalf("bot %d: enabled %t after %d attempts, %+v", run.row.BotID, run.row.Enabled, run.attempts, result)
				}
			}
		})
	})
	t.Run("refused by one channel, another gone", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newProvisionRuns(t, &provisionTelegram{gone: map[int64]bool{9002: true}, refuse: func(method string, channelID, _ int64) error {
				if method == "admin" && channelID == 9003 {
					return tgerr.New(400, "ADMINS_TOO_MUCH")
				}
				return nil
			}}, count)
			r.finish()
			attempts := r.runs[0].job.MaxAttempts
			r.expectLookupsOfTheGone(9002) // none after the fourth attempt
			r.expect(map[string]int{"login": count, "name": count, "admins": 1, "admin": count + attempts*count})
			for _, run := range r.runs {
				results := r.results(run)
				if run.row.Enabled || run.attempts != attempts || results[9001].State != bots.ChannelAdministrator || results[9002].Error != "CHANNEL_INVALID" || results[9003].Error != "ADMINS_TOO_MUCH" {
					t.Fatalf("bot %d: enabled %t after %d attempts, %+v", run.row.BotID, run.row.Enabled, run.attempts, results)
				}
			}
		})
	})
	t.Run("name of another account", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newProvisionRuns(t, &provisionTelegram{signedIn: signedIn(), refuse: func(method string, _, _ int64) error {
				if method == "name" {
					return tgerr.New(400, "USERNAME_NOT_OCCUPIED")
				}
				return nil
			}}, 1)
			_ = r.attempt(t.Context(), r.runs[0])
			r.expect(map[string]int{"name": 1, "channel": 1, "admins": 1})
			for _, channel := range provisionChannels {
				if result := r.results(r.runs[0])[channel]; result.Error != "USERNAME_NOT_OCCUPIED" {
					t.Errorf("channel %d: %+v", channel, result)
				}
			}
		})
	})
}

func TestProvisionGoesOnAfterARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 48
		ctx, stop := context.WithCancel(t.Context())
		telegram := &provisionTelegram{}
		// The server stops while bot 724 is added to its third channel.
		telegram.refuse = func(method string, channelID, botID int64) error {
			if method == "admin" && channelID == 9003 && botID == 724 && ctx.Err() == nil {
				stop()
				return ctx.Err()
			}
			return nil
		}
		r := newProvisionRuns(t, telegram, count)
		for _, run := range r.runs {
			if r.attempt(ctx, run) != nil {
				break
			}
		}
		if results := r.results(r.runs[24]); len(results) != 2 {
			t.Fatalf("results of the bot that was interrupted: %+v, want the two channels that took it", results)
		}
		r.restart()
		r.finish()
		// The channels name bot 724 by themselves, so not even its name is looked up again.
		r.expect(map[string]int{"login": count, "name": count, "channel": 3 + 3, "admins": 1 + 1, "admin": 3*count + 1})
		for _, run := range r.runs {
			if !run.row.Enabled {
				t.Errorf("bot %d is off", run.row.BotID)
			}
		}
	})
}

func TestProvisionWaitsForAFloodWithoutSpendingAttempts(t *testing.T) {
	for _, method := range []string{"login", "name", "channel", "admin"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				telegram := &provisionTelegram{refuse: func(asked string, _, _ int64) error {
					if asked == method && time.Since(start) < 7*time.Hour {
						return tgerr.New(420, "FLOOD_WAIT_25200")
					}
					return nil
				}}
				r := newProvisionRuns(t, telegram, 1)
				run := r.runs[0]
				err := r.attempt(t.Context(), run)
				if run.snoozes != 1 || run.job.Attempt != 1 || time.Until(run.next) != 7*time.Hour || telegram.requests[method] != 1 {
					t.Fatalf("Work() = %v; next try in %s, attempt %d, requests %v", err, time.Until(run.next), run.job.Attempt, telegram.requests)
				}
				if !strings.Contains(run.row.LastError.String, "FLOOD_WAIT") {
					t.Error("the page does not tell why the bot waits")
				}
				r.finish()
				if !run.row.Enabled || run.attempts != 2 || telegram.requests[method] > 4 {
					t.Fatalf("enabled %t after %d runs, requests %v", run.row.Enabled, run.attempts, telegram.requests)
				}
			})
		})
	}
}

// Telegram's wait counts also when another channel refused the bot before it.
func TestProvisionWaitsForAFloodAfterARefusal(t *testing.T) {
	for _, refusal := range []*tgerr.Error{tgerr.New(400, "ADMINS_TOO_MUCH"), tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN")} {
		t.Run(refusal.Type, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				telegram := &provisionTelegram{refuse: func(method string, channelID, _ int64) error {
					switch flooded := time.Since(start) < 7*time.Hour; {
					case method == "admin" && channelID == 9001 && flooded:
						return refusal
					case method == "admin" && channelID == 9002 && flooded:
						return tgerr.New(420, "FLOOD_WAIT_25200")
					}
					return nil
				}}
				r := newProvisionRuns(t, telegram, 1)
				run := r.runs[0]
				err := r.attempt(t.Context(), run)
				if run.snoozes != 1 || run.job.Attempt != 1 || time.Until(run.next) != 7*time.Hour {
					t.Fatalf("Work() = %v; next try in %s, attempt %d", err, time.Until(run.next), run.job.Attempt)
				}
				if r.finish(); !run.row.Enabled {
					t.Fatalf("off after %d runs", run.attempts)
				}
			})
		})
	}
}

// The owner who asks again can have taken the bot out of a channel since the last attempt.
func TestProvisionAskedForAgainAsksEveryChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refused := true
		telegram := &provisionTelegram{refuse: func(method string, channelID, _ int64) error {
			if method == "admin" && channelID == 9003 && refused {
				return tgerr.New(400, "ADMINS_TOO_MUCH")
			}
			return nil
		}}
		r := newProvisionRuns(t, telegram, 1)
		run := r.runs[0]
		_ = r.attempt(t.Context(), run)
		if !telegram.admins[9001][700] {
			t.Fatal("the first channel did not take the bot")
		}
		time.Sleep(time.Minute)
		delete(telegram.admins[9001], 700)
		refused = false
		run.job.Metadata = fmt.Appendf(nil, `{"bot_id":700,"asked_at":%q}`, time.Now().Format(time.RFC3339Nano))
		if err := r.attempt(t.Context(), run); err != nil || !run.row.Enabled {
			t.Fatalf("Work() = %v, enabled %t", err, run.row.Enabled)
		}
		for _, channel := range provisionChannels {
			if !telegram.admins[channel][700] {
				t.Errorf("the bot is on without channel %d", channel)
			}
		}
	})
}
