package telegramstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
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
