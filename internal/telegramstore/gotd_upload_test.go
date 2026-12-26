package telegramstore

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/cache"
)

type interruptedUploadRunner struct {
	cancel context.CancelCauseFunc
	cause  error
}

func (r interruptedUploadRunner) Run(context.Context, int64, Operation, func(context.Context, *tg.Client) error) error {
	if r.cause != nil {
		r.cancel(r.cause)
	}
	// Model a runner that returns nil without completing the upload callback.
	return nil
}

func TestGotdUploadWithoutCompletedCallback(t *testing.T) {
	for _, cause := range []error{nil, context.Canceled, context.DeadlineExceeded} {
		name := "no callback"
		if cause != nil {
			name = cause.Error()
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			storage := NewGotdStorage(interruptedUploadRunner{cancel: cancel, cause: cause}, nil)
			part, err := storage.Upload(ctx, UploadRequest{
				UserID: 1, ChannelID: 2, Name: "part", Size: 4, Reader: strings.NewReader("data"),
			})
			want := cause
			if want == nil {
				want = ErrClientUnavailable
			}
			if !errors.Is(err, want) || errors.Is(err, ErrMessageNotFound) {
				t.Fatalf("Upload() = %v, want %v, not ErrMessageNotFound", err, want)
			}
			if part != (StoredPart{}) {
				t.Fatalf("Upload() returned a stored part on failure: %+v", part)
			}
		})
	}
}

func TestGotdUploadReturnsFloodWaitTheGateGaveUp(t *testing.T) {
	for name, size := range map[string]int64{"small": 4, "big": 11 << 20} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				api := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
					if _, ok := input.(*tg.ChannelsGetChannelsRequest); ok {
						output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 2, AccessHash: 3}}}
						return nil
					}
					return tgerr.New(420, "FLOOD_WAIT_3600")
				}))
				started := time.Now()
				_, err := NewGotdStorage(channelSelectionRunner{api: api}, nil).Upload(t.Context(), UploadRequest{
					UserID: 1, ChannelID: 2, Name: "part", Size: size, Reader: strings.NewReader(strings.Repeat("x", int(size))),
				})
				if wait, flood := tgerr.AsFloodWait(err); !flood || wait != time.Hour {
					t.Errorf("Upload() = %v, want the flood wait of an hour", err)
				}
				if took := time.Since(started); took > time.Second {
					t.Errorf("Upload() took %s", took)
				}
			})
		})
	}
}

func TestGotdUploadTellsThatItsSourceFailed(t *testing.T) {
	gone := errors.New("the client has gone")
	api := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		switch input.(type) {
		case *tg.ChannelsGetChannelsRequest:
			output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 2, AccessHash: 3}}}
		case *tg.UploadSaveFilePartRequest, *tg.UploadSaveBigFilePartRequest:
			output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
		default:
			t.Errorf("%T after the source failed", input)
		}
		return nil
	}))
	for name, size := range map[string]int64{"small": 4, "big": 11 << 20} {
		t.Run(name, func(t *testing.T) {
			_, err := NewGotdStorage(channelSelectionRunner{api: api}, nil).Upload(t.Context(), UploadRequest{
				UserID: 1, ChannelID: 2, Name: "part", Size: size,
				Reader: io.MultiReader(strings.NewReader(strings.Repeat("x", int(size/2))), iotest.ErrReader(gone)),
			})
			if !errors.Is(err, ErrUploadSource) || !errors.Is(err, gone) {
				t.Errorf("Upload() = %v, want %v and %v", err, ErrUploadSource, gone)
			}
		})
	}
}

// nextAccountRunner gives each run the next account, as the runner of the bots does after a failure.
type nextAccountRunner struct {
	accounts []int64
	api      func(accountID int64) *tg.Client
	ran      []int64
}

func (r *nextAccountRunner) Run(ctx context.Context, userID int64, operation Operation, fn func(context.Context, *tg.Client) error) error {
	account := r.accounts[min(len(r.ran), len(r.accounts)-1)]
	if operation == OperationManage {
		account = userID
	}
	r.ran = append(r.ran, account)
	return fn(WithClientID(ctx, account), r.api(account))
}

func TestUploadGoesOnWhenABotIsNotInTheChannel(t *testing.T) {
	refused, readOnly := tgerr.New(400, "CHANNEL_INVALID"), tgerr.New(403, "CHAT_WRITE_FORBIDDEN")
	for _, tt := range []struct {
		name     string
		accounts []int64 // 1 is the owner
		outside  []int64
		sendErr  error
		ran      []int64
		stored   int
		gone     bool // for everybody
	}{
		{"next bot", []int64{101, 102, 1}, []int64{101}, nil, []int64{101, 102}, 1, false},
		{"account of the owner", []int64{101, 102, 1}, []int64{101, 102}, nil, []int64{101, 102, 1}, 1, false},
		{"many bots outside", []int64{101, 102, 103, 104, 105, 1}, []int64{101, 102, 103, 104, 105}, nil, []int64{101, 102, 103, 104, 1}, 1, false},
		{"nobody is in the channel", []int64{101, 1}, []int64{101, 1}, nil, []int64{101, 1}, 0, true},
		{"no bots, no channel", []int64{1}, []int64{1}, nil, []int64{1}, 0, true},
		// The account only looks: the body is not sent again.
		{"refused after the body was read", []int64{101, 1}, nil, refused, []int64{101, 1}, 0, false},
		{"gone after the body was read", []int64{101, 1}, []int64{1}, refused, []int64{101, 1}, 0, true},
		{"the bot may not write", []int64{101, 1}, nil, readOnly, []int64{101}, 0, false},
		{"the account may not write", []int64{1}, nil, readOnly, []int64{1}, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var saved string
			stored := 0
			runner := &nextAccountRunner{accounts: tt.accounts, api: func(accountID int64) *tg.Client {
				return tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
					switch in := input.(type) {
					case *tg.ChannelsGetChannelsRequest:
						if slices.Contains(tt.outside, accountID) {
							return refused
						}
						output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 2, AccessHash: accountID}}}
					case *tg.UploadSaveFilePartRequest:
						saved += string(in.Bytes)
						output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
					case *tg.MessagesSendMediaRequest:
						if tt.sendErr != nil {
							return tt.sendErr
						}
						stored++
						output.(*tg.UpdatesBox).Updates = &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateNewChannelMessage{Message: &tg.Message{
							ID: 5, PeerID: &tg.PeerChannel{ChannelID: 2}, Media: &tg.MessageMediaDocument{Document: &tg.Document{ID: 9, Size: int64(len(saved))}},
						}}}}
					default:
						t.Errorf("unexpected request %T", input)
					}
					return nil
				}))
			}}
			part, err := NewGotdStorage(runner, nil).Upload(t.Context(), UploadRequest{UserID: 1, ChannelID: 2, Name: "part", Size: 4, Reader: strings.NewReader("data")})
			if !slices.Equal(runner.ran, tt.ran) || stored != tt.stored {
				t.Fatalf("Upload() ran on %v and stored %d messages, want %v and %d", runner.ran, stored, tt.ran, tt.stored)
			}
			want := tt.sendErr
			if want == nil {
				want = refused
			}
			if gone, ok := errors.AsType[*ChannelUnavailableError](err); ok != tt.gone || ok && gone.ChannelID != 2 {
				t.Errorf("Upload() = %v, want a channel that is gone: %t", err, tt.gone)
			}
			if tt.stored == 0 && !errors.Is(err, want) || tt.stored == 1 && (err != nil || part.MessageID != 5 || saved != "data") {
				t.Fatalf("Upload() = %+v, %v with the bytes %q", part, err, saved)
			}
		})
	}
}

// A passing fault of the account must not be told as a channel that is gone.
func TestUploadDoesNotCallTheChannelGoneWithoutAnAnswerAboutIt(t *testing.T) {
	for _, fault := range []error{tgerr.New(420, "FLOOD_WAIT_9"), tgerr.New(401, "AUTH_KEY_UNREGISTERED"), tgerr.New(500, "INTERNAL"), io.ErrUnexpectedEOF, context.DeadlineExceeded} {
		for _, inside := range []bool{false, true} { // the bot is refused at the lookup, or after the body
			runner := &nextAccountRunner{accounts: []int64{101, 1}, api: func(accountID int64) *tg.Client {
				return tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
					switch input.(type) {
					case *tg.ChannelsGetChannelsRequest:
						if accountID == 1 {
							return fault
						}
						if inside {
							output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 2, AccessHash: 3}}}
							return nil
						}
					case *tg.UploadSaveFilePartRequest:
						output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
						return nil
					}
					return tgerr.New(400, "CHANNEL_PRIVATE")
				}))
			}}
			_, err := NewGotdStorage(runner, nil).Upload(t.Context(), UploadRequest{UserID: 1, ChannelID: 2, Name: "part", Size: 4, Reader: strings.NewReader("data")})
			if _, gone := errors.AsType[*ChannelUnavailableError](err); err == nil || gone {
				t.Errorf("the account got %v, bot in the channel %t: Upload() = %v", fault, inside, err)
			}
		}
	}
}

func TestUploadForgetsAChannelThatIsGone(t *testing.T) {
	gone, bodies := false, 0
	runner := &nextAccountRunner{accounts: []int64{101}, api: func(int64) *tg.Client {
		return tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
			switch input.(type) {
			case *tg.UploadSaveFilePartRequest:
				bodies++
				output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
				return nil
			case *tg.ChannelsGetChannelsRequest:
				if !gone {
					output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 2, AccessHash: 3}}}
					return nil
				}
			}
			gone = true
			return tgerr.New(400, "CHANNEL_PRIVATE")
		}))
	}}
	storage := NewGotdStorage(runner, cache.NewMemoryCache(1<<20))
	for attempt := range 2 {
		_, err := storage.Upload(t.Context(), UploadRequest{UserID: 1, ChannelID: 2, Name: "part", Size: 4, Reader: strings.NewReader("data")})
		if _, ok := errors.AsType[*ChannelUnavailableError](err); !ok || bodies != 1 {
			t.Fatalf("attempt %d = %v after %d bodies, want a channel that is gone after 1", attempt, err, bodies)
		}
	}
}

// Another bot can store the part, so its failure must not wait for an account that does not answer.
func TestUploadDoesNotWaitLongForTheAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := &nextAccountRunner{accounts: []int64{101}, api: func(accountID int64) *tg.Client {
			return tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
				switch input.(type) {
				case *tg.UploadSaveFilePartRequest:
					output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
				case *tg.ChannelsGetChannelsRequest:
					if accountID == 1 {
						<-ctx.Done()
						return ctx.Err()
					}
					output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Channel{ID: 2, AccessHash: 3}}}
				default:
					return tgerr.New(400, "CHANNEL_PRIVATE")
				}
				return nil
			}))
		}}
		started := time.Now()
		_, err := NewGotdStorage(runner, nil).Upload(t.Context(), UploadRequest{UserID: 1, ChannelID: 2, Name: "part", Size: 4, Reader: strings.NewReader("data")})
		if _, gone := errors.AsType[*ChannelUnavailableError](err); gone || !tgerr.Is(err, "CHANNEL_PRIVATE") || time.Since(started) > time.Minute {
			t.Errorf("Upload() = %v after %s", err, time.Since(started))
		}
	})
}
