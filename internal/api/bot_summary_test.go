package api

import (
	"encoding/json"
	"strings"
	"testing"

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
