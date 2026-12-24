package bots

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
)

// ChannelState tells what the last try to add a bot to a channel found out.
type ChannelState string

const (
	ChannelAdministrator ChannelState = "administrator"
	ChannelRefused       ChannelState = "refused"
	ChannelNotMember     ChannelState = "not_member"
	ChannelFailed        ChannelState = "failed" // no answer about the bot itself
	ChannelUntried       ChannelState = "untried"
)

// ChannelResult holds names from closed sets and the codes of Telegram, never the text of an error.
type ChannelResult struct {
	State   ChannelState  `json:"state"`
	Reason  FailureReason `json:"reason,omitempty"`
	Error   string        `json:"error,omitempty"`
	At      time.Time     `json:"at"`
	RetryAt time.Time     `json:"retryAt,omitzero"`
}

// ProvisionReport is the column provision_report of a bot.
type ProvisionReport struct {
	At       time.Time               `json:"at"`
	RetryAt  time.Time               `json:"retryAt,omitzero"` // of the sign-in of the bot
	Channels map[int64]ChannelResult `json:"channels,omitempty"`
}

// NewProvisionReport takes the error of the sign-in of the bot, or else the answer for each
// channel: nil for a bot that became an administrator.
func NewProvisionReport(at time.Time, signIn error, answers map[int64]error) ProvisionReport {
	report := ProvisionReport{At: at.UTC(), Channels: make(map[int64]ChannelResult, len(answers))}
	if wait, ok := tgerr.AsFloodWait(signIn); ok {
		report.RetryAt = report.At.Add(wait)
	}
	for channelID, err := range answers {
		report.Channels[channelID] = channelResult(report.At, err)
	}
	return report
}

func channelResult(at time.Time, err error) ChannelResult {
	if err == nil {
		return ChannelResult{State: ChannelAdministrator, At: at}
	}
	result := ChannelResult{State: ChannelFailed, Reason: ClassifyFailure(err.Error()), Error: TelegramError(err), At: at}
	if wait, ok := tgerr.AsFloodWait(err); ok {
		result.RetryAt = at.Add(wait)
	}
	answer, ok := tgerr.As(err)
	switch {
	case !ok || answer.Code != 400 && answer.Code != 403 && answer.Code != 406:
	case answer.IsOneOf("USER_NOT_PARTICIPANT", "USER_KICKED"):
		result.State = ChannelNotMember
	case !answer.IsOneOf("FRESH_CHANGE_ADMINS_FORBIDDEN"):
		result.State = ChannelRefused
	}
	return result
}

// RecordProvision stores the reports by bot ID. Channels that a report does not name keep their result.
func RecordProvision(ctx context.Context, q *sqlcgen.Queries, userID int64, reports map[int64]ProvisionReport) error {
	type record struct {
		BotID  int64           `json:"bot_id"`
		Report ProvisionReport `json:"report"`
	}
	records := make([]record, 0, len(reports))
	for botID, report := range reports {
		records = append(records, record{botID, report})
	}
	encoded, err := json.Marshal(records)
	if err != nil {
		return fmt.Errorf("encode bot provisioning reports: %w", err)
	}
	if err := q.RecordBotProvision(ctx, sqlcgen.RecordBotProvisionParams{Reports: encoded, UserID: userID}); err != nil {
		return fmt.Errorf("store bot provisioning reports: %w", err)
	}
	return nil
}

// Report returns the stored answers for the given channels only: one that is gone needs no repair.
func Report(row *sqlcgen.Bot, channels []*sqlcgen.Channel) ProvisionReport {
	var stored ProvisionReport
	if json.Unmarshal(row.ProvisionReport, &stored) != nil {
		return ProvisionReport{}
	}
	known := make(map[int64]ChannelResult, len(channels))
	for _, channel := range channels {
		if result, ok := stored.Channels[channel.ChannelID]; ok {
			known[channel.ChannelID] = result
		}
	}
	stored.Channels = known
	return stored
}

// Failed counts the channels in which the last try failed.
func (r ProvisionReport) Failed() (count int32) {
	for _, result := range r.Channels {
		if result.State != ChannelAdministrator {
			count++
		}
	}
	return count
}

// LastFailure returns the newest answer that is not an administrator.
func (r ProvisionReport) LastFailure() (last ChannelResult) {
	for _, result := range r.Channels {
		if result.State != ChannelAdministrator && !result.At.Before(last.At) {
			last = result
		}
	}
	return last
}

// telegramCode finds the names of Telegram's answers in the text of a tgerr.Error.
var telegramCode = regexp.MustCompile(`rpc error code \d+: ([A-Z][A-Z0-9_]{2,63})\b`)

// TelegramError returns the name of Telegram's answer, or "".
func TelegramError(err error) string {
	if answer, ok := tgerr.As(err); ok {
		return StoredTelegramError(answer.Error())
	}
	return ""
}

// StoredTelegramError returns the name of the answer that ClassifyFailure chose from the same text.
func StoredTelegramError(lastError string) string {
	reason := ClassifyFailure(lastError)
	for _, match := range telegramCode.FindAllStringSubmatch(lastError, -1) {
		if ClassifyFailure(match[1]) == reason {
			return match[1]
		}
	}
	return ""
}

// Advice is the next step that an answer of Telegram proves.
type Advice string

const (
	AdviceRemove      Advice = "remove"
	AdviceNewToken    Advice = "new_token"
	AdviceAllowGroups Advice = "allow_groups"
	AdviceWait        Advice = "wait"
)

// freshAdminLimit is the longest time for which Telegram keeps a new sign-in from changing admins.
const freshAdminLimit = 48 * time.Hour

// Advise returns no advice where the answer leaves more than one cause. until is the end of a wait
// that Telegram named.
func Advise(row *sqlcgen.Bot, report ProvisionReport, now time.Time) (advice Advice, until time.Time) {
	code := StoredTelegramError(row.LastError.String)
	fromChannel := false
	var waits []time.Time
	if report.RetryAt.After(now) {
		waits = append(waits, report.RetryAt)
	}
	open := false // a wait whose end Telegram does not name
	found := map[Advice]bool{}
	for _, result := range report.Channels {
		fromChannel = fromChannel || result.Error != "" && result.Error == code
		switch {
		case result.Error == "INPUT_USER_DEACTIVATED":
			found[AdviceRemove] = true
		case result.Error == "BOT_GROUPS_BLOCKED":
			found[AdviceAllowGroups] = true
		case result.RetryAt.After(now):
			waits = append(waits, result.RetryAt)
		case result.Error == "FRESH_CHANGE_ADMINS_FORBIDDEN" && now.Before(result.At.Add(freshAdminLimit)):
			open = true
		}
	}
	// The same answers to a request about a channel would be about the account of the owner. Only
	// the sign-in of the bot itself switches it off for them.
	if !row.Enabled && !fromChannel {
		switch code {
		case "USER_DEACTIVATED", "USER_DEACTIVATED_BAN":
			found[AdviceRemove] = true
		case "ACCESS_TOKEN_INVALID", "ACCESS_TOKEN_EXPIRED":
			found[AdviceNewToken] = true
		}
	}
	for _, advice := range []Advice{AdviceRemove, AdviceNewToken, AdviceAllowGroups} {
		if found[advice] {
			return advice, time.Time{}
		}
	}
	if len(waits) > 0 && !open {
		return AdviceWait, slices.MaxFunc(waits, time.Time.Compare)
	}
	if open {
		return AdviceWait, time.Time{}
	}
	return "", time.Time{}
}

// WasOn tells a bot that the server switched off from one that never worked: only a bot that was
// switched on has its name in the database.
func WasOn(row *sqlcgen.Bot) bool {
	return strings.TrimSpace(row.Username.String) != "" || row.LastUsedAt.Valid
}
