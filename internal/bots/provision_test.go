package bots

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func answer(code int, message string) error {
	return fmt.Errorf("add Telegram bot secret_name as admin in channel 1234567890: %w", tgerr.New(code, message))
}

func TestAdviceNeedsAProof(t *testing.T) {
	now := time.Now()
	const channel = 1234567890
	registered := []*sqlcgen.Channel{{ChannelID: channel}}
	for name, tc := range map[string]struct {
		signIn, invite error
		enabled        bool
		age            time.Duration
		state          ChannelState
		reason         FailureReason
		code           string
		advice         Advice
		until          bool
	}{
		"works":                          {state: ChannelAdministrator, enabled: true},
		"flood wait":                     {invite: answer(420, "FLOOD_WAIT_600"), state: ChannelFailed, reason: FailureRateLimited, code: "FLOOD_WAIT", advice: AdviceWait, until: true},
		"flood wait is over":             {invite: answer(420, "FLOOD_WAIT_600"), age: time.Hour, state: ChannelFailed, reason: FailureRateLimited, code: "FLOOD_WAIT"},
		"new sign-in":                    {invite: answer(406, "FRESH_CHANGE_ADMINS_FORBIDDEN"), state: ChannelFailed, reason: FailureAdminChangeTooEarly, code: "FRESH_CHANGE_ADMINS_FORBIDDEN", advice: AdviceWait},
		"no new sign-in any more":        {invite: answer(406, "FRESH_CHANGE_ADMINS_FORBIDDEN"), age: 49 * time.Hour, state: ChannelFailed, reason: FailureAdminChangeTooEarly, code: "FRESH_CHANGE_ADMINS_FORBIDDEN"},
		"deleted bot":                    {invite: answer(400, "INPUT_USER_DEACTIVATED"), state: ChannelRefused, reason: FailureAccountDeleted, code: "INPUT_USER_DEACTIVATED", advice: AdviceRemove},
		"setting at BotFather":           {invite: answer(400, "BOT_GROUPS_BLOCKED"), state: ChannelRefused, reason: FailureGroupsBlocked, code: "BOT_GROUPS_BLOCKED", advice: AdviceAllowGroups},
		"full channel":                   {invite: answer(400, "ADMINS_TOO_MUCH"), state: ChannelRefused, reason: FailureTooManyAdmins, code: "ADMINS_TOO_MUCH"},
		"channel gone":                   {invite: fmt.Errorf("%w: %w", telegramstore.ErrInvalidChannel, answer(400, "CHANNEL_INVALID")), enabled: true, state: ChannelRefused, reason: FailureChannelUnavailable, code: "CHANNEL_INVALID"},
		"channel gone, no answer":        {invite: telegramstore.ErrInvalidChannel, enabled: true, state: ChannelFailed, reason: FailureChannelUnavailable},
		"kicked":                         {invite: answer(400, "USER_KICKED"), state: ChannelNotMember, reason: FailureRemovedFromChannel, code: "USER_KICKED"},
		"no connection":                  {invite: errors.New("could not connect to Telegram"), state: ChannelFailed, reason: FailureConnection},
		"account of the owner":           {invite: answer(401, "USER_DEACTIVATED"), state: ChannelFailed, reason: FailureOwnerAccount, code: "USER_DEACTIVATED"},
		"token revoked":                  {signIn: tgerr.New(400, "ACCESS_TOKEN_EXPIRED"), reason: FailureTokenRejected, code: "ACCESS_TOKEN_EXPIRED", advice: AdviceNewToken},
		"banned bot":                     {signIn: tgerr.New(401, "USER_DEACTIVATED_BAN"), reason: FailureAccountDeleted, code: "USER_DEACTIVATED_BAN", advice: AdviceRemove},
		"PostgreSQL is away":             {signIn: errors.New("get bot: failed to connect to `user=teldrive database=x`: connection refused"), reason: FailureDatabase},
		"cut connection":                 {signIn: errors.New("read: EOF"), enabled: true, reason: FailureConnection},
		"token of another account":       {signIn: ErrNotBot, reason: FailureTokenRejected},
		"flood wait of the sign-in":      {signIn: tgerr.New(420, "FLOOD_WAIT_600"), enabled: true, reason: FailureRateLimited, code: "FLOOD_WAIT", advice: AdviceWait, until: true},
		"the same answer while it is on": {signIn: tgerr.New(401, "USER_DEACTIVATED"), enabled: true, reason: FailureAccountDeleted, code: "USER_DEACTIVATED"},
	} {
		t.Run(name, func(t *testing.T) {
			var answers map[int64]error
			if tc.signIn == nil {
				answers = map[int64]error{channel: tc.invite, 5: errors.New("a channel that is gone")}
			}
			encoded, err := json.Marshal(NewProvisionReport(now.Add(-tc.age), tc.signIn, answers))
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(encoded), "secret") {
				t.Fatalf("the report has the text of an error: %s", encoded)
			}
			row := &sqlcgen.Bot{Enabled: tc.enabled, ProvisionReport: encoded}
			if err := errors.Join(tc.signIn, tc.invite); err != nil {
				row.LastError = pgtype.Text{String: err.Error(), Valid: true}
				if reason, code := ClassifyFailure(row.LastError.String), StoredTelegramError(row.LastError.String); reason != tc.reason || code != tc.code {
					t.Errorf("stored error = %s %s, want %s %s", reason, code, tc.reason, tc.code)
				}
			}
			report := Report(row, registered)
			if result := report.Channels[channel]; result.State != tc.state || tc.state != "" && (result.Reason != tc.reason || result.Error != tc.code) {
				t.Errorf("channel = %+v, want %s %s %s", result, tc.state, tc.reason, tc.code)
			}
			if failed := tc.invite != nil; (report.Failed() == 1) != failed {
				t.Errorf("%d failed channels, want only the registered one", report.Failed())
			}
			last := LastFailure(row, report, now)
			if last.Reason != tc.reason || last.Error != tc.code || last.Advice != tc.advice || last.Until.IsZero() == tc.until {
				t.Errorf("LastFailure() = %+v, want %s %s %q", last, tc.reason, tc.code, tc.advice)
			}
		})
	}
}

// A server without reports left only the text. It proves something about the bot only if the bot
// itself got the answer.
func TestAdviceForAStoredTextNeedsAProof(t *testing.T) {
	for text, want := range map[string]Failure{
		"add Telegram bot x as admin in channel 1: rpc error code 401: USER_DEACTIVATED":          {Reason: FailureOwnerAccount, Error: "USER_DEACTIVATED"},
		"resolve Telegram bot x: rpc error code 401: USER_DEACTIVATED_BAN":                        {Reason: FailureOwnerAccount, Error: "USER_DEACTIVATED_BAN"},
		"rpc error code 401: USER_DEACTIVATED":                                                    {Reason: FailureAccountDeleted, Error: "USER_DEACTIVATED", Advice: AdviceTryAgain},
		"Telegram bot token revoked or account deactivated: rpc error code 401: USER_DEACTIVATED": {Reason: FailureAccountDeleted, Error: "USER_DEACTIVATED", Advice: AdviceRemove},
		"rpc error code 400: ACCESS_TOKEN_EXPIRED":                                                {Reason: FailureTokenRejected, Error: "ACCESS_TOKEN_EXPIRED", Advice: AdviceNewToken},
		"add Telegram bot x as admin in channel 1: rpc error code 400: INPUT_USER_DEACTIVATED: x": {Reason: FailureAccountDeleted, Error: "INPUT_USER_DEACTIVATED", Advice: AdviceRemove},
	} {
		row := &sqlcgen.Bot{LastError: pgtype.Text{String: text, Valid: true}}
		if got := LastFailure(row, Report(row, nil), time.Now()); got != want {
			t.Errorf("%q: %+v, want %+v", text, got, want)
		}
	}
}

func TestStoredTelegramErrorNamesTheCauseThatIsShown(t *testing.T) {
	text := errors.Join(answer(420, "FLOOD_WAIT_5"), answer(400, "ADMINS_TOO_MUCH")).Error()
	if code := StoredTelegramError(text); code != "ADMINS_TOO_MUCH" {
		t.Errorf("StoredTelegramError() = %q, want the code of %s", code, ClassifyFailure(text))
	}
	if code := StoredTelegramError("rpc error code 500: see /home/owner"); code != "" {
		t.Errorf("free text became the code %q", code)
	}
	if code := TelegramError(context.Canceled); code != "" {
		t.Errorf("TelegramError() = %q", code)
	}
}
