package telegramstore

import (
	"context"
	"fmt"
	"maps"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// channelHistory answers as Telegram does for a channel with the messages 1 to size.
type channelHistory struct {
	size     int
	message  func(id int) tg.MessageClass // nil: not in the history
	requests int
}

func (h *channelHistory) Invoke(_ context.Context, input bin.Encoder, output bin.Decoder) error {
	var messages []tg.MessageClass
	switch request := input.(type) {
	case *tg.ChannelsGetChannelsRequest:
		output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 9, Broadcast: true}}}
		return nil
	case *tg.MessagesGetHistoryRequest:
		from := h.size
		if request.OffsetID > 0 {
			from = request.OffsetID - 1
		}
		from -= request.AddOffset
		// The limit counts the messages that Telegram withholds, too.
		for id := from; id > max(0, from-request.Limit); id-- {
			if message := h.message(id); message != nil {
				messages = append(messages, message)
			}
		}
	case *tg.ChannelsGetMessagesRequest:
		if len(request.ID) > 100 {
			return fmt.Errorf("%d messages in one request", len(request.ID))
		}
		for _, id := range request.ID {
			if message := h.message(id.(*tg.InputMessageID).ID); message != nil {
				messages = append(messages, message)
			}
		}
	default:
		return fmt.Errorf("unexpected RPC %T", input)
	}
	h.requests++
	output.(*tg.MessagesMessagesBox).Messages = &tg.MessagesChannelMessages{Messages: messages, Count: h.size}
	return nil
}

func film(id int) tg.MessageClass {
	return &tg.Message{ID: id, Media: &tg.MessageMediaDocument{Document: &tg.Document{ID: int64(id)}}}
}

func TestListingGoesOnAfterAShortPage(t *testing.T) {
	created := func(id int) tg.MessageClass {
		return &tg.MessageService{ID: id, Action: &tg.MessageActionChannelCreate{}}
	}
	for name, test := range map[string]struct {
		size     int
		message  func(int) tg.MessageClass
		listed   int
		requests int
	}{
		"one message withheld": {1000, func(id int) tg.MessageClass { return map[bool]tg.MessageClass{true: film(id)}[id != 750] }, 999, 10},
		"message 1 deleted":    {250, func(id int) tg.MessageClass { return map[bool]tg.MessageClass{true: film(id)}[id != 1] }, 249, 4},
		"last page has only a service message": {101, func(id int) tg.MessageClass {
			return map[bool]tg.MessageClass{true: created(id), false: film(id)}[id == 1]
		}, 100, 2},
		"nothing in the channel":   {0, film, 0, 1},
		"a whole page withheld":    {1000, func(id int) tg.MessageClass { return map[bool]tg.MessageClass{true: film(id)}[id <= 400 || id > 600] }, 800, 10},
		"the newest page withheld": {1000, func(id int) tg.MessageClass { return map[bool]tg.MessageClass{true: film(id)}[id <= 850] }, 850, 10},
		"every message withheld":   {300, func(int) tg.MessageClass { return nil }, 0, 3},
		"nothing below 1,000":      {1100, func(id int) tg.MessageClass { return map[bool]tg.MessageClass{true: film(id)}[id > 1000] }, 100, 7},
	} {
		t.Run(name, func(t *testing.T) {
			history := &channelHistory{size: test.size, message: test.message}
			storage := &GotdStorage{runner: channelSelectionRunner{api: tg.NewClient(history)}}
			seen := map[int64]bool{}
			request := ListDocumentMessagesRequest{UserID: 1, ChannelID: 9, Limit: 100}
			for {
				page, err := storage.ListDocumentMessages(t.Context(), request)
				if err != nil {
					t.Fatal(err)
				}
				for _, message := range page.Messages {
					seen[message.ID] = true
				}
				if page.Exhausted {
					break
				}
				if page.BeforeID <= 0 || request.BeforeID > 0 && page.BeforeID >= request.BeforeID {
					t.Fatalf("the listing does not go on after %d: %+v", request.BeforeID, page)
				}
				request.BeforeID = page.BeforeID
			}
			if len(seen) != test.listed || history.requests != test.requests {
				t.Errorf("%d messages in %d requests, want %d in %d", len(seen), history.requests, test.listed, test.requests)
			}
		})
	}
}

func TestMessageWithoutItsDocumentIsMarkedInTheListing(t *testing.T) {
	history := &channelHistory{size: 2, message: func(id int) tg.MessageClass {
		if id == 2 {
			return &tg.Message{ID: id, Media: &tg.MessageMediaDocument{Document: &tg.DocumentEmpty{ID: 2}}}
		}
		return film(id)
	}}
	storage := &GotdStorage{runner: channelSelectionRunner{api: tg.NewClient(history)}}
	page, err := storage.ListDocumentMessages(t.Context(), ListDocumentMessagesRequest{UserID: 1, ChannelID: 9, Limit: 100})
	if err != nil || len(page.Messages) != 2 || !page.Messages[0].Empty || page.Messages[1].Empty {
		t.Fatalf("page = %+v, %v", page, err)
	}
}

func TestListingTellsOtherMessagesFromEmptyOnes(t *testing.T) {
	for want, message := range map[bool][]tg.MessageClass{
		true:  {&tg.Message{ID: 1, Message: "text"}, &tg.MessageService{ID: 1}, &tg.Message{ID: 1, Media: &tg.MessageMediaPhoto{}}},
		false: {&tg.MessageEmpty{ID: 1}, film(1)},
	} {
		for _, message := range message {
			history := &channelHistory{size: 1, message: func(int) tg.MessageClass { return message }}
			storage := &GotdStorage{runner: channelSelectionRunner{api: tg.NewClient(history)}}
			page, err := storage.ListDocumentMessages(t.Context(), ListDocumentMessagesRequest{UserID: 1, ChannelID: 9, Limit: 100})
			if err != nil || page.Other != want {
				t.Errorf("%T: other messages %t, %v; want %t", message, page.Other, err, want)
			}
		}
	}
}

func TestDocumentsExist(t *testing.T) {
	history := &channelHistory{message: func(id int) tg.MessageClass {
		switch id {
		case 2:
			return &tg.MessageEmpty{ID: id}
		case 3:
			return &tg.Message{ID: id, Media: &tg.MessageMediaDocument{Document: &tg.DocumentEmpty{ID: 3}}}
		case 4:
			return &tg.Message{ID: id}
		case 5:
			return nil // no answer
		}
		return film(id)
	}}
	storage := &GotdStorage{runner: channelSelectionRunner{api: tg.NewClient(history)}}
	var ids []int64
	want := map[int64]bool{1 << 40: false}
	for id := int64(1); id <= 250; id++ {
		ids = append(ids, id)
		if id != 5 {
			want[id] = id < 2 || id > 4
		}
	}
	got, err := storage.DocumentsExist(t.Context(), 1, 9, append(ids, 1<<40))
	if err != nil || !maps.Equal(got, want) || history.requests != 3 {
		t.Fatalf("DocumentsExist() = %d answers in %d requests, %v; want %d in 3", len(got), history.requests, err, len(want))
	}
}

// Only an answer for a message that was asked for may say that its content is lost.
func TestDocumentsExistTakesOnlyWhatItAskedFor(t *testing.T) {
	history := &channelHistory{message: func(id int) tg.MessageClass {
		switch id {
		case 1:
			return &tg.MessageEmpty{ID: 7}
		case 2:
			return &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: 8}}
		}
		return film(id)
	}}
	storage := &GotdStorage{runner: channelSelectionRunner{api: tg.NewClient(history)}}
	got, err := storage.DocumentsExist(t.Context(), 1, 9, []int64{1, 2, 3})
	if want := map[int64]bool{3: true}; err != nil || !maps.Equal(got, want) {
		t.Fatalf("DocumentsExist() = %v, %v; want %v", got, err, want)
	}
}
