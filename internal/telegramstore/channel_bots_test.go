package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type channelBots struct {
	ids     []int64
	refused map[int64]error
}

func (b channelBots) ChannelBots(context.Context, int64, *tg.Client) ([]*tg.InputUser, map[int64]error, error) {
	users := make([]*tg.InputUser, 0, len(b.ids))
	for _, id := range b.ids {
		users = append(users, &tg.InputUser{UserID: id})
	}
	return users, b.refused, nil
}

func TestNewChannelLeavesOutOnlyBotsThatTelegramRefuses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answers map[int64]error
		unknown map[int64]error
		members []int64
		failed  int64
	}{
		{name: "all accepted", members: []int64{11, 12, 13}},
		{name: "one refused", answers: map[int64]error{12: tgerr.New(400, "ADMINS_TOO_MUCH")}, members: []int64{11, 13}},
		{name: "one deleted", answers: map[int64]error{11: tgerr.New(400, "INPUT_USER_DEACTIVATED")}, members: []int64{12, 13}},
		{name: "one without a name", unknown: map[int64]error{14: tgerr.New(400, "USERNAME_NOT_OCCUPIED")}, members: []int64{11, 12, 13}},
		{name: "every bot refused", answers: map[int64]error{
			11: tgerr.New(400, "ADMINS_TOO_MUCH"), 12: tgerr.New(400, "ADMINS_TOO_MUCH"), 13: tgerr.New(400, "ADMINS_TOO_MUCH"),
		}, failed: 11},
		{name: "session of the owner too new", answers: map[int64]error{12: tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN")}, failed: 12},
		{name: "owner lost the channel rights", answers: map[int64]error{11: tgerr.New(403, "CHAT_ADMIN_REQUIRED")}, failed: 11},
		{name: "no connection", answers: map[int64]error{13: errors.New("connection reset by peer")}, failed: 13},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := b2Storage(t, func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
				switch request := in.(type) {
				case *tg.ChannelsCreateChannelRequest:
					return b2Reply(out, &tg.Updates{Chats: []tg.ChatClass{b2Channel(202)}})
				case *tg.ChannelsEditAdminRequest:
					if err := tc.answers[request.UserID.(*tg.InputUser).UserID]; err != nil {
						return err
					}
					return b2Reply(out, &tg.Updates{})
				}
				return fmt.Errorf("unexpected %T", in)
			}, nil, WithBotProvider(channelBots{ids: []int64{11, 12, 13}, refused: tc.unknown}))

			channel, err := storage.CreateChannel(t.Context(), 1, "storage")
			if channel.ID != 202 {
				t.Fatalf("CreateChannel() = %+v, %v; the channel is lost", channel, err)
			}
			if tc.failed != 0 {
				var refused *ChannelBotError
				if !errors.As(err, &refused) || refused.BotID != tc.failed {
					t.Fatalf("CreateChannel() error = %v, want one that names bot %d", err, tc.failed)
				}
				return
			}
			if err != nil || channel.Bots == nil || !slices.Equal(channel.Bots.Members, tc.members) {
				t.Fatalf("CreateChannel() = %+v, %v; want the members %v", channel, err, tc.members)
			}
			if want := len(tc.answers) + len(tc.unknown); len(channel.Bots.Refused) != want {
				t.Fatalf("refused bots = %v, want %d with their reason", channel.Bots.Refused, want)
			}
		})
	}
}

func TestFinishChannelAddsTheBotsToAChannelThatExists(t *testing.T) {
	for _, tc := range []struct {
		name   string
		lookup error
		answer error
		id     int64
	}{
		{name: "finished", id: 202},
		{name: "refused again", answer: tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN"), id: 202},
		{name: "not reachable", lookup: errors.New("connection reset by peer"), id: 202},
		{name: "deleted by the owner", lookup: tgerr.New(400, "CHANNEL_INVALID")},
		{name: "not visible any more", lookup: tgerr.New(400, "CHANNEL_PRIVATE")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := b2Storage(t, func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
				switch in.(type) {
				case *tg.ChannelsGetChannelsRequest:
					if tc.lookup != nil {
						return tc.lookup
					}
					return b2Reply(out, &tg.MessagesChats{Chats: []tg.ChatClass{b2Channel(202)}})
				case *tg.ChannelsEditAdminRequest:
					if tc.answer != nil {
						return tc.answer
					}
					return b2Reply(out, &tg.Updates{})
				}
				return fmt.Errorf("unexpected %T", in)
			}, nil, WithBotProvider(channelBots{ids: []int64{11}}))

			channel, err := storage.FinishChannel(t.Context(), 1, 202)
			if channel.ID != tc.id || (err == nil) != (tc.lookup == nil && tc.answer == nil) {
				t.Fatalf("FinishChannel() = %+v, %v; want channel %d", channel, err, tc.id)
			}
		})
	}
}
