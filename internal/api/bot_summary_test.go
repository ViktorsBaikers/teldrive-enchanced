package api

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func TestBotSummaryNamesTheFailureWithoutItsText(t *testing.T) {
	const private = " token 777:AAsecret of private_bot in channel 1234567890 at /home/owner/session.db"
	signedOut := &telegramstore.LoginLostError{UserID: 1}
	for text, want := range map[string]gen.BotFailureReason{
		"rpc error code 400: ACCESS_TOKEN_EXPIRED":                                gen.BotFailureReasonTokenRejected,
		"Telegram bot token revoked or account deactivated":                       gen.BotFailureReasonTokenRejected,
		bots.ErrNotBot.Error():                                                    gen.BotFailureReasonTokenRejected,
		"rpc error code 420: FLOOD_WAIT (5)\nrpc error code 400: ADMINS_TOO_MUCH": gen.BotFailureReasonTooManyAdmins,
		"rpc error code 406: FRESH_CHANGE_ADMINS_FORBIDDEN":                       gen.BotFailureReasonAdminChangeTooEarly,
		"rpc error code 400: CHAT_ADMIN_REQUIRED":                                 gen.BotFailureReasonAdminRightsMissing,
		"rpc error code 400: CHANNEL_PRIVATE":                                     gen.BotFailureReasonChannelUnavailable,
		signedOut.Error():                                                         gen.BotFailureReasonSignedOut,
		"rpc error code 401: AUTH_KEY_UNREGISTERED":                               gen.BotFailureReasonSignedOut,
		"rpc error code 420: FLOOD_WAIT (30)":                                     gen.BotFailureReasonRateLimited,
		"could not connect to Telegram: context deadline exceeded":                gen.BotFailureReasonConnectionFailed,
		"bot provisioning failed":                                                 gen.BotFailureReasonOther,
		"":                                                                        gen.BotFailureReasonOther,
	} {
		summary := botSummary(&sqlcgen.Bot{BotID: 1, ConsecutiveFailures: 3, LastError: pgtype.Text{String: text + private, Valid: true}}, nil)
		if got := summary.LastFailureReason.Value; got != want || got.Validate() != nil {
			t.Errorf("%q is %q, want %q", text, got, want)
		}
		body, err := json.Marshal(&summary)
		if err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{"AAsecret", "777", "private_bot", "1234567890", "/home", "session.db", "rpc"} {
			if strings.Contains(string(body), secret) {
				t.Errorf("%q reaches the API: %s", secret, body)
			}
		}
	}
	if summary := botSummary(&sqlcgen.Bot{BotID: 1, Enabled: true}, nil); summary.LastFailureReason.Set {
		t.Errorf("a bot without an error has the reason %q", summary.LastFailureReason.Value)
	}
}

// Refused for groups, then a run that ends with an unknown error, then one that succeeds.
func TestBotSummaryTakesReasonAndAdviceFromOneAnswer(t *testing.T) {
	const channel = 9001
	refused := tgerr.New(400, "BOT_GROUPS_BLOCKED")
	now := time.Now()
	for _, step := range []struct {
		name            string
		signIn, invited error
		channels        bool // the run came as far as the channels
		stored          error
		enabled         bool
		reason          gen.BotFailureReason
		code            string
		advice          gen.BotAdvice
	}{
		{name: "refused", invited: refused, channels: true, stored: refused, reason: gen.BotFailureReasonGroupsBlocked, code: "BOT_GROUPS_BLOCKED", advice: gen.BotAdviceAllowGroups},
		{name: "unknown error", signIn: errors.New("strange"), stored: errors.New("strange"), reason: gen.BotFailureReasonOther, advice: "try_again"},
		{name: "unknown error of a channel", invited: tgerr.New(500, "INTERNAL"), channels: true, stored: tgerr.New(500, "INTERNAL"), reason: gen.BotFailureReasonOther, code: "INTERNAL", advice: "check_channels"},
		{name: "new sign-in, the task waits", invited: tgerr.New(406, "FRESH_CHANGE_ADMINS_FORBIDDEN"), channels: true, reason: gen.BotFailureReasonAdminChangeTooEarly, code: "FRESH_CHANGE_ADMINS_FORBIDDEN", advice: gen.BotAdviceWait},
		{name: "refused, then a transfer failed", invited: refused, channels: true, stored: errors.New("strange"), reason: gen.BotFailureReasonOther, advice: "try_again"},
		{name: "success", channels: true, enabled: true},
	} {
		t.Run(step.name, func(t *testing.T) {
			// What the database has after the run: the channel keeps its answer if the run did not come to it.
			answers := map[int64]error{channel: refused}
			if step.channels {
				answers[channel] = step.invited
			}
			encoded, err := json.Marshal(bots.NewProvisionReport(now, step.signIn, answers))
			if err != nil {
				t.Fatal(err)
			}
			row := &sqlcgen.Bot{BotID: 1, Enabled: step.enabled, ProvisionReport: encoded}
			if step.stored != nil {
				row.LastError = pgtype.Text{String: step.stored.Error(), Valid: true}
			}
			got := botSummary(row, []*sqlcgen.Channel{{ChannelID: channel}})
			if got.LastFailureReason.Value != step.reason || got.TelegramError.Value != step.code || got.Advice.Value != step.advice {
				t.Errorf("reason %q, code %q, advice %q; want %q, %q, %q", got.LastFailureReason.Value, got.TelegramError.Value, got.Advice.Value, step.reason, step.code, step.advice)
			}
		})
	}
}
