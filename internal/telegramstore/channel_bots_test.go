package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type channelBots struct {
	ids []int64
}

func (b channelBots) ChannelBots(context.Context, int64, *tg.Client) ([]*tg.InputUser, error) {
	users := make([]*tg.InputUser, 0, len(b.ids))
	for _, id := range b.ids {
		users = append(users, &tg.InputUser{UserID: id})
	}
	return users, nil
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
