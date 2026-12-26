package bots

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestActivateMemberNeedsEveryChannel(t *testing.T) {
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pool := onepool.New(t, map[string]any{
		"ListChannels": &sqlcgen.Channel{UserID: 1001, ChannelID: 9002, Name: "storage"},
		"ActivateBot":  &sqlcgen.Bot{UserID: 1001, BotID: 7, Enabled: true},
	})
	service, err := NewService(pool, cipher, healthlessVerifier{})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.ActivateMember(t.Context(), 1001, 7, "bot", []*sqlcgen.Channel{{ChannelID: 9001}}); !errors.Is(err, ErrChannelsChanged) {
		t.Fatalf("ActivateMember() = %v without channel 9002, want ErrChannelsChanged", err)
	}
	if err := service.ActivateMember(t.Context(), 1001, 7, "bot", []*sqlcgen.Channel{{ChannelID: 9001}, {ChannelID: 9002}}); err != nil {
		t.Fatalf("ActivateMember() = %v", err)
	}
}

type healthlessVerifier struct{}

func (healthlessVerifier) Verify(context.Context, string) (Identity, error) { return Identity{}, nil }
