//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// tokenFile holds bots 9, 100, 20, 1000 and 3 with a secret part each.
func tokenFile(t *testing.T, mode os.FileMode) string {
	name := filepath.Join(t.TempDir(), "tokens")
	if err := os.WriteFile(name, []byte("9:SECRET-nine\n100:SECRET-hundred\n\n20:SECRET-twenty\n1000:SECRET-k\n3:SECRET-three\n"), mode); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestReadTokensTakesTheLastBotsByNumber(t *testing.T) {
	tokens, err := readTokens(tokenFile(t, 0o600), 3, 2)
	if err != nil || !slices.Equal(tokens, []string{"100:SECRET-hundred", "1000:SECRET-k"}) {
		t.Fatalf("%v", err)
	}
	broken := tokenFile(t, 0o600)
	for text, name := range map[string]string{"SECRET-without-a-number\n": "is not a bot token", "7:SECRET-a\n7:SECRET-b\n": "twice", "7:SECRET-a\n": "too few"} {
		if err := os.WriteFile(broken, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readTokens(broken, 0, 2); err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: %v", name, err)
		}
	}
	link := broken + "-link"
	if err := os.Symlink(broken, link); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{link, tokenFile(t, 0o640), broken + "-none"} {
		if _, err := readTokens(name, 0, 1); err == nil {
			t.Error("a link, an open mode or a missing file was accepted")
		}
	}
}

// api answers like Telegram for a channel with the title and the rights given.
type api struct {
	title    string
	rights   tg.ChatAdminRights
	wrongBot bool
	fail     func(bin.Encoder) error
	sent     []bin.Encoder
}

func (a *api) Invoke(_ context.Context, input bin.Encoder, output bin.Decoder) error {
	a.sent = append(a.sent, input)
	if a.fail != nil {
		if err := a.fail(input); err != nil {
			return err
		}
	}
	switch r := input.(type) {
	case *tg.ChannelsGetChannelsRequest:
		output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{
			&tg.Channel{ID: r.ID[0].(*tg.InputChannel).ChannelID, AccessHash: 5, Title: a.title, AdminRights: a.rights}}}
	case *tg.ContactsResolveUsernameRequest:
		var id int64
		fmt.Sscanf(r.Username, "bot%d", &id)
		if a.wrongBot {
			id++
		}
		*output.(*tg.ContactsResolvedPeer) = tg.ContactsResolvedPeer{Users: []tg.UserClass{&tg.User{ID: id, AccessHash: id, Bot: true}}}
	case *tg.ChannelsEditAdminRequest:
		output.(*tg.UpdatesBox).Updates = &tg.Updates{}
	default:
		return fmt.Errorf("unexpected request %T", input)
	}
	return nil
}

func (a *api) Run(ctx context.Context, _ int64, _ telegramstore.Operation, fn func(context.Context, *tg.Client) error) error {
	return fn(ctx, tg.NewClient(telegram.InvokeFunc(a.Invoke)))
}

// takes gives the bots in this order, as the runner of the server does.
type takes struct {
	*api
	ids []int64
}

func (r *takes) Run(ctx context.Context, user int64, op telegramstore.Operation, fn func(context.Context, *tg.Client) error) error {
	id := r.ids[0]
	r.ids = r.ids[1:]
	return r.api.Run(telegramstore.WithClientID(ctx, id), user, op, fn)
}

func TestBotsUseOnlyTheTestChannel(t *testing.T) {
	s := newStand(t)
	channelID := s.channel(testName)
	if err := installGuard(t.Context(), s.cfg, testName); err != nil {
		t.Fatal(err)
	}
	s.login()
	s.sql("INSERT INTO teldrive.channels (channel_id, user_id, name, selected) VALUES ($1, $2, $3, true)", channelID, int64(userID), testName)
	var out bytes.Buffer
	file := tokenFile(t, 0o600)
	if err := runBots(t.Context(), s.cfg, "bots-add", file, 3, 2, &out); err != nil {
		t.Fatal(err)
	}
	if err := runBots(t.Context(), s.cfg, "bots-add", file, 0, 5, io.Discard); err == nil {
		t.Error("bots were added twice")
	}
	if err := runBots(t.Context(), s.cfg, "bots-login", "", 0, 0, io.Discard); err == nil {
		t.Error("the emulator logged a bot in")
	}
	step, err := openBotStep(t.Context(), s.cfg, &out)
	if err != nil {
		t.Fatal(err)
	}
	defer step.pool.Close()
	step.pause = 0
	count := func(query string) (n int) {
		t.Helper()
		if err := step.pool.QueryRow(t.Context(), query).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := count("SELECT count(*) FROM teldrive.river_job"); n != 0 {
		t.Errorf("%d jobs were queued", n)
	}
	if n := count("SELECT count(*) FROM teldrive.bots WHERE enabled OR session IS NOT NULL OR position('SECRET'::bytea IN token_ciphertext) > 0"); n != 0 {
		t.Errorf("%d bots are enabled, have a session or an open token", n)
	}
	good := &api{title: testName, rights: tg.ChatAdminRights{PostMessages: true}}
	if err := step.admit(t.Context(), good); err == nil || len(good.sent) != 1 {
		t.Errorf("bots without a login were admitted: %v", err)
	}
	if err := step.admitted(t.Context()); err == nil {
		t.Error("bots without a login were marked")
	}

	var asked []int64
	verify := func(_ context.Context, b *sqlcgen.Bot) (bots.Identity, error) {
		asked = append(asked, b.BotID)
		if len(asked) == 2 {
			return bots.Identity{}, fmt.Errorf("download with bot %d: %w", b.BotID, tgerr.New(420, "FLOOD_WAIT_7"))
		}
		return bots.Identity{ID: b.BotID, Username: fmt.Sprintf("bot%d", b.BotID)}, nil
	}
	err = step.login(t.Context(), verify)
	if err == nil || !strings.Contains(err.Error(), "bot 2 of 2: rpc error code 420: FLOOD_WAIT (7)") || strings.Contains(err.Error(), "1000") {
		t.Fatalf("login: %v", err)
	}
	if err := step.login(t.Context(), verify); err != nil || !slices.Equal(asked, []int64{100, 1000, 1000}) {
		t.Fatalf("a bot logged in twice: %v, %v", asked, err)
	}
	names := filepath.Join(t.TempDir(), "names")
	if err := step.names(t.Context(), names); err != nil {
		t.Fatal(err)
	}
	if text, _ := os.ReadFile(names); string(text) != "@bot100\n@bot1000\n" {
		t.Errorf("names %q", text)
	}

	for name, bad := range map[string]*api{
		"another title": {title: "Films"}, "another account": {title: testName, wrongBot: true},
		"flood wait": {title: testName, fail: failOnResolve},
	} {
		if err := step.admit(t.Context(), bad); err == nil {
			t.Errorf("%s: no error", name)
		}
		for _, r := range bad.sent {
			if _, ok := r.(*tg.ChannelsEditAdminRequest); ok {
				t.Errorf("%s: rights were changed", name)
			}
		}
		if len(bad.sent) > 2 {
			t.Errorf("%s: went on after the error", name)
		}
	}
	good.sent = nil
	if err := step.admit(t.Context(), good); err != nil {
		t.Fatal(err)
	}
	edits := 0
	for _, r := range good.sent {
		if edit, ok := r.(*tg.ChannelsEditAdminRequest); ok {
			edits++
			edit.AdminRights.SetFlags()
			if edit.Channel.(*tg.InputChannel).ChannelID != channelID || edit.AdminRights != postOnly() {
				t.Errorf("rights %+v in channel %v", edit.AdminRights, edit.Channel)
			}
		}
	}
	if edits != 2 || count("SELECT count(*) FROM teldrive.bots WHERE enabled") != 2 {
		t.Errorf("%d bots admitted", edits)
	}

	for name, tc := range map[string]struct {
		api *api
		ids []int64
		ok  bool
	}{
		"both":               {good, []int64{100, 1000}, true},
		"one twice":          {good, []int64{100, 100}, false},
		"the user account":   {good, []int64{100, userID}, false},
		"no right to post":   {&api{title: testName}, []int64{100, 1000}, false},
		"another channel":    {&api{title: "Films", rights: good.rights}, []int64{100, 1000}, false},
		"not in the channel": {&api{title: testName, fail: func(bin.Encoder) error { return tgerr.New(400, "CHANNEL_INVALID") }}, []int64{100, 1000}, false},
	} {
		if err := step.check(t.Context(), &takes{tc.api, tc.ids}); (err == nil) != tc.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := (noFallback{}).Run(t.Context(), 1, "", nil); err == nil {
		t.Error("the user account can take the place of a bot")
	}
	if strings.Contains(out.String(), "SECRET") || strings.Contains(out.String(), "100") {
		t.Errorf("output %q", out.String())
	}
}

func postOnly() tg.ChatAdminRights {
	rights := tg.ChatAdminRights{PostMessages: true}
	rights.SetFlags()
	return rights
}

func failOnResolve(input bin.Encoder) error {
	if _, ok := input.(*tg.ContactsResolveUsernameRequest); ok {
		return tgerr.New(420, "FLOOD_WAIT_30")
	}
	return nil
}

func TestPublicErrorHidesAccounts(t *testing.T) {
	if text := publicError(fmt.Errorf("download with bot 4711: %w", errors.New("dial"))).Error(); strings.Contains(text, "4711") {
		t.Error(text)
	}
}
