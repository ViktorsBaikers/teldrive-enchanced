package channels

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

// retryCreator adds bot 12 only after refusals attempts. gone is a channel that the owner deleted.
type retryCreator struct {
	created, finished []int64
	refusals          int
	gone              int64
	refused           map[int64]error
	members           []int64
	offline           bool // no new channel can be made
	during            func()
}

func (c *retryCreator) bots(id int64) (RemoteChannel, error) {
	if c.refusals > 0 {
		c.refusals--
		return RemoteChannel{ID: id, Name: "storage"}, &telegramstore.ChannelBotError{BotID: 12, Err: tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN")}
	}
	members := c.members
	if members == nil {
		members = []int64{11}
	}
	return RemoteChannel{ID: id, Name: "storage", Bots: &telegramstore.ChannelBots{Members: members, Refused: c.refused}}, nil
}

func (c *retryCreator) Create(context.Context, int64, string) (RemoteChannel, error) {
	if c.offline {
		return RemoteChannel{}, errors.New("no connection")
	}
	id := int64(9001 + len(c.created))
	c.created = append(c.created, id)
	if c.during != nil {
		c.during()
	}
	return c.bots(id)
}

func (c *retryCreator) Finish(_ context.Context, _, channelID int64) (RemoteChannel, error) {
	c.finished = append(c.finished, channelID)
	if channelID == c.gone {
		return RemoteChannel{}, telegramstore.ErrInvalidChannel
	}
	return c.bots(channelID)
}

func (*retryCreator) Delete(context.Context, int64, int64) error { return errors.New("never deletes") }

type requeuedBots struct{ ids, known []int64 }

func (r *requeuedBots) InsertLeftOutBotProvision(_ context.Context, _ int64, ids, known []int64) ([]string, error) {
	r.ids, r.known = append(r.ids, ids...), known
	return nil, nil
}

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &out
}

func logged(t *testing.T, out *bytes.Buffer, message string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(out.String()) {
		var fields map[string]any
		if err := json.Unmarshal([]byte(line), &fields); err != nil {
			t.Fatal(err)
		}
		if fields["msg"] == message {
			lines = append(lines, fields)
		}
	}
	return lines
}

type (
	references struct{ ReferenceCount int64 }
	unlocked   struct{ Released bool }
)

func TestFailedAllocationGoesOnWithTheSameChannel(t *testing.T) {
	for _, tc := range []struct {
		name       string
		references int64
		gone       int64
		created    []int64
		finished   []int64
	}{
		{name: "same channel", created: []int64{9001}, finished: []int64{9001, 9001}},
		{name: "owner deleted it", gone: 9001, created: []int64{9001, 9002}, finished: []int64{9001, 9002}},
		{name: "in use by now", references: 5, created: []int64{9001, 9002, 9003}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := captureLog(t)
			channel := &sqlcgen.Channel{ChannelID: 9001, UserID: 1001, Name: "storage"}
			pool := onepool.New(t, map[string]any{
				"ReleaseAdvisoryLock": &unlocked{true}, "CountChannelReferences": &references{tc.references}, "CreateChannel": channel, "SelectChannel": channel,
			})
			creator := &retryCreator{refusals: 2, gone: tc.gone}
			service := NewService(pool, creator, Config{AutoCreate: true})
			for range 2 {
				_, err := service.Resolve(t.Context(), 1001, 0)
				if !tgerr.Is(err, "FRESH_CHANGE_ADMINS_FORBIDDEN") {
					t.Fatalf("Resolve() error = %v, want the refusal", err)
				}
			}
			if id, err := service.Resolve(t.Context(), 1001, 0); err != nil || id != 9001 {
				t.Fatalf("Resolve() = %d, %v after the bots were accepted", id, err)
			}
			if !slices.Equal(creator.created, tc.created) || !slices.Equal(creator.finished, tc.finished) {
				t.Fatalf("created %v and finished %v, want %v and %v", creator.created, creator.finished, tc.created, tc.finished)
			}
			if _, left := service.unfinished.Load(unfinishedKey{userID: 1001}); left {
				t.Fatal("a registered channel is still noted as unfinished")
			}
			lines := logged(t, out, "channel allocation retained")
			if tc.name == "same channel" && len(lines) != 1 {
				t.Fatalf("%d lines for one cause, want 1", len(lines))
			}
			if created := logged(t, out, "channel.created"); len(created) != 1 || created[0]["reason"] != "none_selected" || created[0]["channel_id"] == nil {
				t.Fatalf("lines about the new channel: %v", created)
			}
			if lines[0]["bot_id"] != float64(12) || lines[0]["telegram_error"] != "FRESH_CHANGE_ADMINS_FORBIDDEN" || lines[0]["level"] != "WARN" {
				t.Fatalf("line without the bot or the reason: %v", lines[0])
			}
		})
	}
}

func TestABotOutsideTheNewChannelIsSwitchedOffNamedAndTriedAgain(t *testing.T) {
	for name, refused := range map[string]map[int64]error{
		"refused":                            {12: tgerr.New(400, "ADMINS_TOO_MUCH")},
		"enabled while the channel was made": nil,
	} {
		t.Run(name, func(t *testing.T) {
			out := captureLog(t)
			channel := &sqlcgen.Channel{ChannelID: 9001, UserID: 1001, Name: "storage"}
			pool := onepool.New(t, map[string]any{
				"ReleaseAdvisoryLock": &unlocked{true}, "ListEnabledBots": &sqlcgen.Bot{UserID: 1001, BotID: 12, Enabled: true},
				"CreateChannel": channel, "SelectChannel": channel,
				"ListChannels": []any{&sqlcgen.Channel{ChannelID: 9001}, &sqlcgen.Channel{ChannelID: 8001}, &sqlcgen.Channel{ChannelID: 8002}},
			})
			service := NewService(pool, &retryCreator{refused: refused}, Config{AutoCreate: true})
			requeued := &requeuedBots{}
			service.SetBotProvisioner(requeued)
			if id, err := service.Resolve(t.Context(), 1001, 0); err != nil || id != 9001 {
				t.Fatalf("Resolve() = %d, %v", id, err)
			}
			lines := logged(t, out, "telegram.bot_disabled")
			if len(lines) != 1 || lines[0]["bot_id"] != float64(12) || lines[0]["channel_id"] != float64(9001) || lines[0]["level"] != "WARN" {
				t.Fatalf("lines about the bot: %v", lines)
			}
			if refused != nil && lines[0]["telegram_error"] != "ADMINS_TOO_MUCH" {
				t.Fatalf("line without the reason: %v", lines[0])
			}
			if !slices.Equal(requeued.ids, []int64{12}) || !slices.Equal(requeued.known, []int64{8001, 8002}) {
				t.Fatalf("bots to try again = %+v, want 12 in all but its old channels", requeued)
			}
		})
	}
}

// The storage counts the bots that it was asked to add; others can be enabled by then.
func TestManyBotsOutsideTheNewChannelFailTheAttemptAndStayOn(t *testing.T) {
	for _, tc := range []struct {
		total, missing int
		fails          bool
	}{{48, 1, false}, {48, 12, false}, {48, 13, true}, {48, 47, true}, {2, 1, false}, {3, 1, false}, {3, 2, true}} {
		for _, byHand := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d of %d/by hand=%v", tc.missing, tc.total, byHand), func(t *testing.T) {
				out := captureLog(t)
				creator := &retryCreator{refused: map[int64]error{}, members: []int64{}}
				var enabled []any
				for id := int64(1); id <= int64(tc.total); id++ {
					enabled = append(enabled, &sqlcgen.Bot{UserID: 1001, BotID: id, Enabled: true})
					if id > int64(tc.missing) {
						creator.members = append(creator.members, id)
					} else {
						creator.refused[id] = &telegramstore.ChannelBotError{BotID: id, Err: tgerr.New(400, "ADMINS_TOO_MUCH")}
					}
				}
				channel := &sqlcgen.Channel{ChannelID: 9001, UserID: 1001, Name: "storage"}
				service := NewService(onepool.New(t, map[string]any{
					"ReleaseAdvisoryLock": &unlocked{true}, "CountChannelReferences": &references{}, "ListEnabledBots": enabled, "CreateChannel": channel, "SelectChannel": channel,
				}), creator, Config{AutoCreate: true})
				requeued := &requeuedBots{}
				service.SetBotProvisioner(requeued)
				attempt := func() error {
					if byHand {
						_, err := service.Create(t.Context(), 1001, "by hand", false)
						return err
					}
					_, err := service.Resolve(t.Context(), 1001, 0)
					return err
				}
				err := attempt()
				off := logged(t, out, "telegram.bot_disabled")
				if !tc.fails {
					if err != nil || len(off) != tc.missing || len(requeued.ids) != tc.missing {
						t.Fatalf("%v; %d bots off and %d tried again, want %d", err, len(off), len(requeued.ids), tc.missing)
					}
					return
				}
				if _, ok := errors.AsType[*telegramstore.BotsRefusedError](err); !ok || len(off) != 0 || len(requeued.ids) != 0 {
					t.Fatalf("%v; %d bots off, want an error and none", err, len(off))
				}
				creator.refused, creator.members = nil, nil
				for id := range int64(tc.total) {
					creator.members = append(creator.members, id+1)
				}
				if err := attempt(); err != nil || !slices.Equal(creator.created, []int64{9001}) || !slices.Equal(creator.finished, []int64{9001}) {
					t.Fatalf("%v; created %v, finished %v, want one channel", err, creator.created, creator.finished)
				}
				lines := logged(t, out, "channel allocation retained")
				if len(lines) != 1 || lines[0]["level"] != "WARN" || lines[0]["refused_bots"] != float64(tc.missing) || lines[0]["bots"] != float64(tc.total) ||
					lines[0]["telegram_error"] != "ADMINS_TOO_MUCH" || !strings.Contains(fmt.Sprint(lines[0]["action"]), "no more administrators") {
					t.Fatalf("lines about the refusal: %v", lines)
				}
			})
		}
	}
}

func TestChannelThatIsGoneIsForgottenEvenWithoutANewOne(t *testing.T) {
	captureLog(t)
	creator := &retryCreator{refusals: 1, gone: 9001}
	service := NewService(onepool.New(t, map[string]any{"ReleaseAdvisoryLock": &unlocked{true}, "CountChannelReferences": &references{}}), creator, Config{AutoCreate: true})
	_, _ = service.Resolve(t.Context(), 1001, 0)
	creator.offline = true
	for range 2 {
		if _, err := service.Resolve(t.Context(), 1001, 0); err == nil {
			t.Fatal("Resolve() succeeded without a channel")
		}
	}
	if !slices.Equal(creator.finished, []int64{9001}) {
		t.Fatalf("finished %v, want one look at the channel that is gone", creator.finished)
	}
}

func TestNobodyIsSwitchedOffForAChannelThatTheOwnerDoesNotUse(t *testing.T) {
	for _, missing := range []bool{false, true} {
		for _, many := range []bool{false, true} {
			t.Run(fmt.Sprintf("bot missing=%v/many=%v", missing, many), func(t *testing.T) {
				out := captureLog(t)
				answers := map[string]any{
					"ReleaseAdvisoryLock": &unlocked{true}, "ListEnabledBots": &sqlcgen.Bot{UserID: 1001, BotID: 11, Enabled: true},
					"CreateChannel": &sqlcgen.Channel{ChannelID: 9001}, "SelectChannel": &sqlcgen.Channel{ChannelID: 8001},
				}
				creator := &retryCreator{members: []int64{11}, during: func() {
					answers["GetSelectedChannel"] = &sqlcgen.Channel{ChannelID: 8001, UserID: 1001, Selected: true, Health: sqlcgen.ChannelHealthHealthy}
				}}
				if missing {
					creator.members = []int64{99}
				}
				service := NewService(onepool.New(t, answers), creator, Config{AutoCreate: true})
				requeued := &requeuedBots{}
				service.SetBotProvisioner(requeued)
				var id int64
				var err error
				if many {
					var ids []int64
					if ids, err = service.ResolveMany(t.Context(), 1001, 1); err == nil {
						id = ids[0]
					}
				} else {
					id, err = service.Resolve(t.Context(), 1001, 0)
				}
				if err != nil || id != 8001 {
					t.Fatalf("channel = %d, %v; want the choice of the owner", id, err)
				}
				if off := logged(t, out, "telegram.bot_disabled"); len(off) != 0 || len(requeued.ids) != 0 {
					t.Fatalf("switched off for a channel that is not used: %v", off)
				}
				// Not registered, so no enabled bot is outside a registered channel; kept for the next time.
				_, left := service.unfinished.Load(unfinishedKey{userID: 1001})
				if left != missing || (len(logged(t, out, "channel.created")) == 0) != missing {
					t.Fatalf("kept = %v, want %v; log %s", left, missing, out)
				}
			})
		}
	}
}

func TestNewChannelThatTheOwnerFoundAndSelectedIsNotUsedWithBotsOutside(t *testing.T) {
	out := captureLog(t)
	found := &sqlcgen.Channel{ChannelID: 9001, UserID: 1001, Selected: true, Health: sqlcgen.ChannelHealthUnknown}
	answers := map[string]any{
		"ReleaseAdvisoryLock": &unlocked{true}, "ListEnabledBots": &sqlcgen.Bot{UserID: 1001, BotID: 12, Enabled: true},
		"CreateChannel": found, "SelectChannel": found,
	}
	creator := &retryCreator{during: func() { answers["GetSelectedChannel"] = found }}
	service := NewService(onepool.New(t, answers), creator, Config{AutoCreate: true})
	if id, err := service.Resolve(t.Context(), 1001, 0); err != nil || id != 9001 {
		t.Fatalf("Resolve() = %d, %v", id, err)
	}
	if off := logged(t, out, "telegram.bot_disabled"); len(off) != 1 {
		t.Fatalf("bot 12 is on although the channel in use is without it: %v", off)
	}
}
