package channels

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
}

func (c *retryCreator) bots(id int64) (RemoteChannel, error) {
	if c.refusals > 0 {
		c.refusals--
		return RemoteChannel{ID: id, Name: "storage"}, &telegramstore.ChannelBotError{BotID: 12, Err: tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN")}
	}
	return RemoteChannel{ID: id, Name: "storage", Bots: &telegramstore.ChannelBots{Members: []int64{11}, Refused: c.refused}}, nil
}

func (c *retryCreator) Create(context.Context, int64, string) (RemoteChannel, error) {
	id := int64(9001 + len(c.created))
	c.created = append(c.created, id)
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

type requeuedBots struct{ ids []int64 }

func (r *requeuedBots) InsertBotProvision(_ context.Context, _ int64, ids []int64) ([]string, error) {
	r.ids = append(r.ids, ids...)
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
			if _, left := service.unfinished.Load(int64(1001)); left {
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
			if !slices.Equal(requeued.ids, []int64{12}) {
				t.Fatalf("bots to try again = %v, want 12", requeued.ids)
			}
		})
	}
}
