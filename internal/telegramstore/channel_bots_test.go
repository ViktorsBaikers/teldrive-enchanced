package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type channelBots struct{ ids, nameless []int64 }

func (b channelBots) ChannelBots(context.Context, int64) ([]ChannelBot, error) {
	bots := make([]ChannelBot, 0, len(b.ids))
	for _, id := range b.ids {
		bots = append(bots, ChannelBot{ID: id, Username: fmt.Sprintf("bot%d", id)})
	}
	for _, id := range b.nameless {
		bots = append(bots, ChannelBot{ID: id})
	}
	return bots, nil
}

// b2ResolveBot answers for the names that channelBots makes.
func b2ResolveBot(request *tg.ContactsResolveUsernameRequest, out bin.Decoder) error {
	id, err := strconv.ParseInt(strings.TrimPrefix(request.Username, "bot"), 10, 64)
	if err != nil {
		return err
	}
	return b2Reply(out, &tg.ContactsResolvedPeer{Peer: &tg.PeerUser{UserID: id}, Users: []tg.UserClass{&tg.User{ID: id, Bot: true, AccessHash: id, Username: request.Username}}})
}

func TestNewChannelLeavesOutOnlyBotsThatTelegramRefuses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answers map[int64]error
		names   map[int64]error
		members []int64
		failed  int64
	}{
		{name: "all accepted", members: []int64{11, 12, 13}},
		{name: "one refused", answers: map[int64]error{12: tgerr.New(400, "ADMINS_TOO_MUCH")}, members: []int64{11, 13}},
		{name: "one deleted", answers: map[int64]error{11: tgerr.New(400, "INPUT_USER_DEACTIVATED")}, members: []int64{12, 13}},
		{name: "one with a name that is gone", names: map[int64]error{12: tgerr.New(400, "USERNAME_NOT_OCCUPIED")}, members: []int64{11, 13}},
		{name: "names not answered", names: map[int64]error{12: tgerr.New(500, "INTERNAL")}, failed: 12},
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
				case *tg.ContactsResolveUsernameRequest:
					for id, err := range tc.names {
						if request.Username == fmt.Sprintf("bot%d", id) {
							return err
						}
					}
					return b2ResolveBot(request, out)
				case *tg.ChannelsEditAdminRequest:
					if err := tc.answers[request.UserID.(*tg.InputUser).UserID]; err != nil {
						return err
					}
					return b2Reply(out, &tg.Updates{})
				}
				return fmt.Errorf("unexpected %T", in)
			}, nil, WithBotProvider(channelBots{ids: []int64{11, 12, 13}}))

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
			if want := len(tc.answers) + len(tc.names); len(channel.Bots.Refused) != want {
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
		owner  bool
		id     int64
	}{
		{name: "finished", id: 202},
		{name: "refused again", answer: tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN"), id: 202},
		{name: "not reachable", lookup: errors.New("connection reset by peer"), id: 202},
		{name: "deleted by the owner", lookup: tgerr.New(400, "CHANNEL_INVALID")},
		{name: "not visible any more", lookup: tgerr.New(400, "CHANNEL_PRIVATE")},
		{name: "given away", answer: tgerr.New(403, "CHAT_ADMIN_REQUIRED")},
		{name: "deleted meanwhile", answer: tgerr.New(400, "CHANNEL_INVALID"), id: 202},
		{name: "left meanwhile", answer: tgerr.New(406, "CHANNEL_PRIVATE"), id: 202},
		// A new channel would get the same answer, and every attempt would leave one more.
		{name: "the creator is not let", answer: tgerr.New(403, "CHAT_ADMIN_REQUIRED"), owner: true, id: 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := b2Storage(t, func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
				switch request := in.(type) {
				case *tg.ContactsResolveUsernameRequest:
					return b2ResolveBot(request, out)
				case *tg.ChannelsGetParticipantsRequest:
					return b2Reply(out, &tg.ChannelsChannelParticipants{})
				case *tg.ChannelsGetChannelsRequest:
					if tc.lookup != nil {
						return tc.lookup
					}
					channel := b2Channel(202)
					channel.Creator = tc.owner
					return b2Reply(out, &tg.MessagesChats{Chats: []tg.ChatClass{channel}})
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

// A bot that is left out goes off for all channels, so only few may be.
func TestNewChannelFailsWhenManyBotsAreRefused(t *testing.T) {
	for _, tc := range []struct {
		total, admins, names int // refused as an administrator and by name
		fails                bool
	}{
		{total: 48, admins: 1}, {total: 48, names: 1}, {total: 48, admins: 12}, {total: 48, admins: 6, names: 6},
		{total: 48, admins: 13, fails: true}, {total: 48, names: 13, fails: true}, {total: 48, admins: 7, names: 6, fails: true},
		{total: 48, admins: 47, fails: true}, {total: 48, names: 47, fails: true}, {total: 48, admins: 48, fails: true}, {total: 48, names: 48, fails: true},
		{total: 2, admins: 1}, {total: 3, admins: 1}, {total: 3, names: 1}, {total: 3, admins: 1, names: 1, fails: true}, {total: 1, admins: 1, fails: true}, {total: 1, names: 1, fails: true},
	} {
		t.Run(fmt.Sprintf("%d and %d of %d", tc.admins, tc.names, tc.total), func(t *testing.T) {
			var provider channelBots
			for id := int64(1); id <= int64(tc.total); id++ {
				provider.ids = append(provider.ids, id)
			}
			withName := int64(tc.total - tc.names)
			storage := b2Storage(t, func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
				switch request := in.(type) {
				case *tg.ChannelsCreateChannelRequest:
					return b2Reply(out, &tg.Updates{Chats: []tg.ChatClass{b2Channel(202)}})
				case *tg.ContactsResolveUsernameRequest:
					if id, _ := strconv.ParseInt(strings.TrimPrefix(request.Username, "bot"), 10, 64); id > withName {
						return tgerr.New(400, "USERNAME_NOT_OCCUPIED")
					}
					return b2ResolveBot(request, out)
				case *tg.ChannelsEditAdminRequest:
					if request.UserID.(*tg.InputUser).UserID > withName-int64(tc.admins) {
						return tgerr.New(400, "ADMINS_TOO_MUCH")
					}
					return b2Reply(out, &tg.Updates{})
				}
				return fmt.Errorf("unexpected %T", in)
			}, nil, WithBotProvider(provider))
			channel, err := storage.CreateChannel(t.Context(), 1, "storage")
			if channel.ID != 202 {
				t.Fatalf("CreateChannel() = %+v, %v; the channel is lost", channel, err)
			}
			if !tc.fails {
				if err != nil || len(channel.Bots.Refused) != tc.admins+tc.names || len(channel.Bots.Members) != tc.total-tc.admins-tc.names {
					t.Fatalf("CreateChannel() = %+v, %v; want %d bots left out", channel.Bots, err, tc.admins+tc.names)
				}
				return
			}
			refused, ok := errors.AsType[*BotsRefusedError](err)
			if !ok || channel.Bots != nil || refused.Total != tc.total || !TooManyRefused(refused.Refused, tc.total) && refused.Refused != tc.total {
				t.Fatalf("CreateChannel() = %+v, %v; want an error with the numbers and no bot left out", channel.Bots, err)
			}
			want := "USERNAME_NOT_OCCUPIED"
			if tc.admins > tc.names {
				want = "ADMINS_TOO_MUCH"
			}
			if tc.admins != tc.names && !tgerr.Is(err, want) {
				t.Fatalf("CreateChannel() error = %v, want the most frequent reason %s", err, want)
			}
			if tgerr.Is(err, "ADMINS_TOO_MUCH") != strings.Contains(err.Error(), "takes no more administrators") {
				t.Fatalf("CreateChannel() error = %v; the limit needs a hint, other reasons do not", err)
			}
		})
	}
}

func TestRepeatGoesOnWhereTelegramStoppedTheLastOne(t *testing.T) {
	var ids []int64
	for id := int64(1); id <= 48; id++ {
		ids = append(ids, id)
	}
	var admins []tg.ChannelParticipantClass
	var calls []string
	allowed := 30
	storage := b2Storage(t, func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
		switch request := in.(type) {
		case *tg.ChannelsCreateChannelRequest:
			return b2Reply(out, &tg.Updates{Chats: []tg.ChatClass{b2Channel(202)}})
		case *tg.ChannelsGetChannelsRequest:
			return b2Reply(out, &tg.MessagesChats{Chats: []tg.ChatClass{b2Channel(202)}})
		case *tg.ChannelsGetParticipantsRequest:
			if _, ok := request.Filter.(*tg.ChannelParticipantsAdmins); !ok || request.Limit < 50 {
				return fmt.Errorf("unexpected request for %T with limit %d", request.Filter, request.Limit)
			}
			calls = append(calls, "admins")
			return b2Reply(out, &tg.ChannelsChannelParticipants{Count: len(admins), Participants: admins})
		case *tg.ContactsResolveUsernameRequest:
			calls = append(calls, "resolve "+request.Username)
			return b2ResolveBot(request, out)
		case *tg.ChannelsEditAdminRequest:
			id := request.UserID.(*tg.InputUser).UserID
			calls = append(calls, fmt.Sprintf("add bot%d", id))
			if allowed == 0 {
				return tgerr.New(400, "SOME_LIMIT")
			}
			allowed--
			admins = append(admins, &tg.ChannelParticipantAdmin{UserID: id, AdminRights: request.AdminRights})
			return b2Reply(out, &tg.Updates{})
		}
		return fmt.Errorf("unexpected %T", in)
	}, nil, WithBotProvider(channelBots{ids: ids}))
	if _, err := storage.CreateChannel(t.Context(), 1, "storage"); !tgerr.Is(err, "SOME_LIMIT") {
		t.Fatalf("CreateChannel() = %v", err)
	}
	if len(calls) != 62 || calls[0] != "resolve bot1" || calls[1] != "add bot1" || calls[61] != "add bot31" {
		t.Fatalf("%d calls: %v; want each name right before its bot and none after the refusal", len(calls), calls)
	}
	// The owner made this one an administrator by hand, without the right to post.
	admins = append(admins, &tg.ChannelParticipantAdmin{UserID: 31}, &tg.ChannelParticipantCreator{UserID: 1})
	calls, allowed = nil, 100
	channel, err := storage.FinishChannel(t.Context(), 1, 202)
	if err != nil || channel.Bots == nil || !slices.Equal(channel.Bots.Members, ids) {
		t.Fatalf("FinishChannel() = %+v, %v; want all bots", channel.Bots, err)
	}
	if len(calls) != 1+2*18 || calls[0] != "admins" || calls[1] != "resolve bot31" {
		t.Fatalf("%d calls: %v; want one list and the 18 missing bots", len(calls), calls)
	}
}

func TestBotNameThatBelongsToAnotherAccountIsNotAdded(t *testing.T) {
	storage := b2Storage(t, func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
		switch request := in.(type) {
		case *tg.ChannelsCreateChannelRequest:
			return b2Reply(out, &tg.Updates{Chats: []tg.ChatClass{b2Channel(202)}})
		case *tg.ContactsResolveUsernameRequest:
			if request.Username == "bot4" {
				request.Username = "bot999"
			}
			return b2ResolveBot(request, out)
		case *tg.ChannelsEditAdminRequest:
			if id := request.UserID.(*tg.InputUser).UserID; id == 999 {
				t.Error("a foreign account became an administrator")
			}
			return b2Reply(out, &tg.Updates{})
		}
		return fmt.Errorf("unexpected %T", in)
	}, nil, WithBotProvider(channelBots{ids: []int64{1, 2, 3, 4, 5, 6, 7}, nameless: []int64{8}}))
	channel, err := storage.CreateChannel(t.Context(), 1, "storage")
	if err != nil || !slices.Equal(channel.Bots.Members, []int64{1, 2, 3, 5, 6, 7}) || channel.Bots.Refused[4] == nil || channel.Bots.Refused[8] == nil {
		t.Fatalf("CreateChannel() = %+v, %v; want bots 4 and 8 left out", channel.Bots, err)
	}
}
