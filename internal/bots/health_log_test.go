package bots

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

type answeringVerifier struct{ err error }

func (v answeringVerifier) Verify(context.Context, string) (Identity, error) {
	return Identity{}, fmt.Errorf("sign in with 7:secret-token: %w", v.err)
}

func TestHealthCheckSaysWhichBotAndWhy(t *testing.T) {
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cipher.Seal("bot-token", []byte("7:secret-token"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		answer  error
		changed any
		want    string
	}{
		{"switched off", tgerr.New(400, "ACCESS_TOKEN_EXPIRED"), &struct{ Changed bool }{true}, "msg=telegram.bot_disabled user_id=1001 bot_id=7 "},
		{"was off already", tgerr.New(400, "ACCESS_TOKEN_EXPIRED"), nil, ""},
		{"no answer", errors.New("network failure"), nil, "msg=telegram.bot_check_inconclusive user_id=1001 bot_id=7 "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })
			answers := map[string]any{"GetBot": &sqlcgen.Bot{UserID: 1001, BotID: 7, Enabled: true, TokenCiphertext: token}}
			if tc.changed != nil {
				answers["DisableUnhealthyBot"] = tc.changed
			}
			service, err := NewService(onepool.New(t, answers), cipher, answeringVerifier{tc.answer})
			if err != nil {
				t.Fatal(err)
			}
			_ = service.CheckHealth(t.Context(), 1001, 7)
			if got := out.String(); (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) || strings.Contains(got, "secret") {
				t.Fatalf("log = %q, want %q and no token", got, tc.want)
			}
		})
	}
}

type namedVerifier string

func (v namedVerifier) Verify(context.Context, string) (Identity, error) {
	return Identity{ID: 7, Username: string(v)}, nil
}

func TestHealthCheckStoresTheNameOfTheBot(t *testing.T) {
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cipher.Seal("bot-token", []byte("7:secret-token"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"storage_bot", ""} {
		service, err := NewService(onepool.New(t, map[string]any{
			"GetBot": &sqlcgen.Bot{UserID: 1001, BotID: 7, Enabled: true, TokenCiphertext: token}, "UpdateBotUsername": errors.New("the name is written"),
		}), cipher, namedVerifier(name))
		if err != nil {
			t.Fatal(err)
		}
		if err := service.CheckHealth(t.Context(), 1001, 7); (err != nil) != (name != "") {
			t.Fatalf("CheckHealth() with the name %q = %v", name, err)
		}
	}
}
