package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/cache"
)

// filmChannel answers channels.getMessages for the messages of a film, 100 ms after the request.
type filmChannel struct {
	message   func(id int) []tg.MessageClass // nil: a document of the same number
	refuse    func(ids []int) error
	reference byte

	mu    sync.Mutex
	asked [][]int
}

func document(id int, reference byte) *tg.MessageMediaDocument {
	return &tg.MessageMediaDocument{Document: &tg.Document{ID: int64(id), Size: int64(1000 + id), FileReference: []byte{reference}}}
}

func (f *filmChannel) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	switch in := input.(type) {
	case *tg.ChannelsGetChannelsRequest:
		output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: simChannel}}}
		return nil
	case *tg.ChannelsGetMessagesRequest:
		var ids []int
		for _, id := range in.ID {
			ids = append(ids, id.(*tg.InputMessageID).ID)
		}
		f.mu.Lock()
		f.asked = append(f.asked, ids)
		f.mu.Unlock()
		if err := sleepContext(ctx, simLatency); err != nil {
			return err
		}
		if f.refuse != nil {
			if err := f.refuse(ids); err != nil {
				return err
			}
		}
		var messages []tg.MessageClass
		for _, id := range slices.Backward(ids) { // Telegram does not promise an order
			if f.message != nil {
				if other := f.message(id); other != nil {
					messages = append(messages, other...)
					continue
				}
			}
			messages = append(messages, &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: simChannel}, Media: document(id, f.reference)})
		}
		output.(*tg.MessagesMessagesBox).Messages = &tg.MessagesChannelMessages{Messages: messages}
		return nil
	}
	return fmt.Errorf("unexpected request %T", input)
}

func messageRange(from, to int64) (ids []int64) {
	for id := from; id < to; id++ {
		ids = append(ids, id)
	}
	return ids
}

// inFilm runs fn in a synctest bubble with a lookup that has an own cache.
func inFilm(t *testing.T, film *filmChannel, fn func(t *testing.T, locate func(ctx context.Context, messageID int64, siblings []int64) (cachedDocumentLocation, error), lookup *documentLookup)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		lookup := &documentLookup{cache: &mapCache{values: map[string]any{}}}
		api := tg.NewClient(film)
		fn(t, func(ctx context.Context, messageID int64, siblings []int64) (cachedDocumentLocation, error) {
			return lookup.locate(WithClientID(ctx, 101), api, simChannel, messageID, siblings)
		}, lookup)
	})
}

// mapCache keeps everything. The real cache has goroutines that outlive a synctest bubble.
type mapCache struct {
	mu     sync.Mutex
	values map[string]any
}

func (c *mapCache) Get(_ context.Context, key string, value any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch found := c.values[key].(type) {
	case cachedDocumentLocation:
		*value.(*cachedDocumentLocation) = found
	case cachedInputChannel:
		*value.(*cachedInputChannel) = found
	default:
		return cache.ErrNotFound
	}
	return nil
}

func (c *mapCache) Set(_ context.Context, key string, value any, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch value := value.(type) {
	case *cachedDocumentLocation:
		c.values[key] = *value
	case *cachedInputChannel:
		c.values[key] = *value
	default:
		return fmt.Errorf("unexpected value %T", value)
	}
	return nil
}

func (c *mapCache) Delete(_ context.Context, keys ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, key := range keys {
		delete(c.values, key)
	}
	return nil
}

func TestOneLookupFindsAllPartsOfAFilm(t *testing.T) {
	film := &filmChannel{}
	inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), lookup *documentLookup) {
		siblings := messageRange(1000, 1250)
		for _, id := range []int64{1180, 1100, 1199, 1249, 1000, 1099, 1180} {
			start := time.Now()
			requests := len(film.asked)
			found, err := locate(t.Context(), id, siblings)
			if err != nil || found.Location.ID != id || found.Size != 1000+id {
				t.Fatalf("message %d: %+v, %v", id, found, err)
			}
			if len(film.asked) > requests && !slices.Contains(film.asked[requests], int(id)) {
				t.Errorf("the first request for message %d asks for others: %v", id, film.asked[requests])
			}
			if waited := time.Since(start); waited > simLatency {
				t.Errorf("message %d took %s, more than one request", id, waited)
			}
		}
		// A viewer who looked before the answer came and asks after it finds the answer.
		if found, err := lookup.ask(t.Context(), tg.NewClient(film), 101, simChannel, siblings[:10]); err != nil || len(found) != 10 {
			t.Errorf("late viewer: %d answers, %v", len(found), err)
		}
		var sizes []int
		for _, ids := range film.asked {
			sizes = append(sizes, len(ids))
		}
		if want := []int{10, 10, 10, 10, 10, 10}; !slices.Equal(sizes, want) {
			t.Errorf("messages in each request = %v, want %v", sizes, want)
		}
	})
}

func TestOneBadMessageDoesNotSpoilTheOthers(t *testing.T) {
	const deleted, serviceOnly, textOnly, foreign, unasked, silent = 11, 12, 13, 14, 15, 16
	film := &filmChannel{message: func(id int) []tg.MessageClass {
		switch id {
		case deleted:
			return []tg.MessageClass{&tg.MessageEmpty{ID: id}}
		case serviceOnly:
			return []tg.MessageClass{&tg.MessageService{ID: id}}
		case textOnly:
			return []tg.MessageClass{&tg.Message{ID: id}}
		case foreign:
			return []tg.MessageClass{&tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: 1}, Media: document(id, 0)}}
		case unasked:
			return []tg.MessageClass{&tg.Message{ID: 99, Media: document(99, 0)}}
		case silent:
			return []tg.MessageClass{}
		}
		return nil
	}}
	inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), _ *documentLookup) {
		siblings := append(messageRange(10, 20), 1<<32+17, 0)
		want := map[int64]error{
			deleted: ErrMessageNotFound, serviceOnly: ErrMessageNotFound, textOnly: ErrDocumentNotFound,
			foreign: ErrMessageNotFound, unasked: ErrMessageNotFound, silent: ErrMessageNotFound, 1<<32 + 17: ErrMessageNotFound,
		}
		for _, id := range siblings[:11] {
			found, err := locate(t.Context(), id, siblings)
			if !errors.Is(err, want[id]) || want[id] == nil && (err != nil || found.Location.ID != id) {
				t.Errorf("message %d: %+v, %v, want error %v", id, found, err, want[id])
			}
		}
	})
	for _, ids := range film.asked {
		if slices.Contains(ids, 0) || len(ids) > 1 && !slices.Equal(ids, []int{10, 11, 12, 13, 14, 15, 16, 17, 18, 19}) {
			t.Errorf("asked for %v", ids)
		}
	}
}

func TestAMessageWithoutAnAnswerIsAskedAlone(t *testing.T) {
	short := true
	film := &filmChannel{message: func(id int) []tg.MessageClass {
		if short && id == 12 {
			short = false
			return []tg.MessageClass{}
		}
		return nil
	}}
	inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), _ *documentLookup) {
		if found, err := locate(t.Context(), 12, messageRange(10, 20)); err != nil || found.Location.ID != 12 {
			t.Fatalf("a short answer made the part look lost: %+v, %v", found, err)
		}
	})
	if want := []int{12}; len(film.asked) != 2 || !slices.Equal(film.asked[1], want) {
		t.Fatalf("requests = %v, want a second one for %v", film.asked, want)
	}
	silent := &filmChannel{message: func(int) []tg.MessageClass { return []tg.MessageClass{} }}
	inFilm(t, silent, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), _ *documentLookup) {
		if _, err := locate(t.Context(), 12, nil); !errors.Is(err, ErrMessageNotFound) || len(silent.asked) != 1 {
			t.Errorf("a single message: %v after %v", err, silent.asked)
		}
	})
}

func TestARefusedBatchIsAskedForOneMessage(t *testing.T) {
	for _, tt := range []struct {
		refusal  error
		requests int
	}{
		{tgerr.New(400, "MSG_ID_INVALID"), 2},
		{tgerr.New(420, "FLOOD_WAIT_30"), 1},
		{tgerr.New(400, "CHANNEL_PRIVATE"), 1},
	} {
		film := &filmChannel{refuse: func(ids []int) error {
			if len(ids) > 1 {
				return tt.refusal
			}
			return nil
		}}
		inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), _ *documentLookup) {
			found, err := locate(t.Context(), 12, messageRange(10, 20))
			if tt.requests == 2 && (err != nil || found.Location.ID != 12) || tt.requests == 1 && !errors.Is(err, tt.refusal) {
				t.Errorf("%v: %+v, %v", tt.refusal, found, err)
			}
			if len(film.asked) != tt.requests {
				t.Errorf("%v: %d requests, want %d", tt.refusal, len(film.asked), tt.requests)
			}
		})
	}
}

func TestViewersAtTheSameMomentShareALookup(t *testing.T) {
	const viewers = 4
	film := &filmChannel{}
	inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), _ *documentLookup) {
		results := make(chan error, viewers)
		for i := range int64(viewers) {
			go func() {
				time.Sleep(time.Duration(i) * simLatency / viewers)
				found, err := locate(t.Context(), 10+i, messageRange(10, 20))
				if err == nil && found.Location.ID != 10+i {
					err = fmt.Errorf("message %d got document %d", 10+i, found.Location.ID)
				}
				results <- err
			}()
		}
		for range viewers {
			if err := <-results; err != nil {
				t.Error(err)
			}
		}
		if len(film.asked) != 1 {
			t.Errorf("requests = %v, want one", film.asked)
		}
	})
}

// A file reference is valid only for the bot that got it.
func TestBotsDoNotShareALookup(t *testing.T) {
	inFilm(t, &filmChannel{}, func(t *testing.T, _ func(context.Context, int64, []int64) (cachedDocumentLocation, error), lookup *documentLookup) {
		var viewers sync.WaitGroup
		for bot := range int64(2) {
			viewers.Go(func() {
				reference := byte(bot + 1)
				api := tg.NewClient(&filmChannel{reference: reference})
				for range 2 { // from Telegram, then from the cache
					found, err := lookup.locate(WithClientID(t.Context(), 101+bot), api, simChannel, 12, messageRange(10, 20))
					if err != nil || !slices.Equal(found.Location.FileReference, []byte{reference}) {
						t.Errorf("bot %d: %+v, %v", bot, found, err)
					}
				}
			})
		}
		viewers.Wait()
	})
}

// Two clients of one bot can live side by side, and only one of them has lost its login.
func TestALostLoginOfAnotherClientIsNotPassedOn(t *testing.T) {
	inFilm(t, &filmChannel{}, func(t *testing.T, _ func(context.Context, int64, []int64) (cachedDocumentLocation, error), lookup *documentLookup) {
		lost := &filmChannel{refuse: func([]int) error { return tgerr.New(406, "AUTH_KEY_DUPLICATED") }}
		healthy := &filmChannel{}
		ctx := WithClientID(t.Context(), 101)
		done := make(chan error)
		go func() {
			_, err := lookup.locate(ctx, tg.NewClient(lost), simChannel, 11, messageRange(10, 20))
			done <- err
		}()
		time.Sleep(simLatency / 2)
		if found, err := lookup.locate(ctx, tg.NewClient(healthy), simChannel, 12, messageRange(10, 20)); err != nil || found.Location.ID != 12 {
			t.Errorf("healthy client: %+v, %v", found, err)
		}
		if err := <-done; !telegram.IsAuthLost(err) {
			t.Errorf("client without login: %v", err)
		}
		if len(healthy.asked) != 1 {
			t.Errorf("requests of the healthy client = %v, want one", healthy.asked)
		}
	})
}

// Without the pool of download clients the session itself looks up the file.
func TestASessionLooksUpAllPartsAtOnce(t *testing.T) {
	film := &filmChannel{}
	inFilm(t, film, func(t *testing.T, _ func(context.Context, int64, []int64) (cachedDocumentLocation, error), lookup *documentLookup) {
		session := &gotdDownloadSession{api: tg.NewClient(film), clientID: 101, documents: lookup, downloadReadBuffers: 1, downloadReadParallel: 1}
		reader, err := session.OpenRange(t.Context(), RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: 12, Length: 10, Siblings: messageRange(10, 20)})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = reader.Read(make([]byte, 1)) // the film has no bytes, only messages
		_ = reader.Close()
		if len(film.asked) != 1 || len(film.asked[0]) != 10 {
			t.Errorf("requests = %v, want one for 10 messages", film.asked)
		}
	})
}

// The viewer that asked leaves before the answer; the other one must not wait longer for it.
func TestALookupSurvivesTheViewerThatAsked(t *testing.T) {
	film := &filmChannel{}
	inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), _ *documentLookup) {
		leaving, leave := context.WithCancel(t.Context())
		left := make(chan error, 1)
		go func() {
			_, err := locate(leaving, 10, messageRange(10, 20))
			left <- err
		}()
		synctest.Wait()
		time.AfterFunc(simLatency/2, leave)
		start := time.Now()
		found, err := locate(t.Context(), 11, messageRange(10, 20))
		if err != nil || found.Location.ID != 11 {
			t.Fatalf("second viewer: %+v, %v", found, err)
		}
		if waited := time.Since(start); waited != simLatency || len(film.asked) != 1 {
			t.Errorf("second viewer waited %s for %v", waited, film.asked)
		}
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Errorf("first viewer: %v", err)
		}
	})
}

func TestARefreshAsksAgainForAllParts(t *testing.T) {
	film := &filmChannel{reference: 1}
	inFilm(t, film, func(t *testing.T, locate func(context.Context, int64, []int64) (cachedDocumentLocation, error), lookup *documentLookup) {
		siblings := messageRange(10, 20)
		if _, err := locate(t.Context(), 12, siblings); err != nil {
			t.Fatal(err)
		}
		film.reference = 2
		request := RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: 12, Siblings: siblings}
		fresh, err := lookup.refresh(WithClientID(t.Context(), 101), tg.NewClient(film), request, 12)
		if err != nil || fresh.Location.FileReference[0] != 2 {
			t.Fatalf("refresh: %+v, %v", fresh, err)
		}
		if next, err := locate(t.Context(), 13, siblings); err != nil || next.Location.FileReference[0] != 2 {
			t.Fatalf("next part: %+v, %v", next, err)
		}
		if len(film.asked) != 2 {
			t.Errorf("requests = %v, want two", film.asked)
		}
		if _, err := lookup.refresh(WithClientID(t.Context(), 101), tg.NewClient(film), request, 77); !errors.Is(err, errDocumentReplaced) {
			t.Errorf("another document: %v", err)
		}
	})
}
