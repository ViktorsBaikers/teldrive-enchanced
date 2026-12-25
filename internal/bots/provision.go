package bots

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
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
	Group   bool          `json:"group,omitempty"` // TelDrive adds no bot to a group, so no bot is missing there
}

// ProvisionReport is the column provision_report of a bot.
type ProvisionReport struct {
	At       time.Time               `json:"at"`
	JobID    int64                   `json:"jobId,omitempty"`  // of the run that asked
	SignIn   *ChannelResult          `json:"signIn,omitempty"` // why the run did not come to the channels
	Channels map[int64]ChannelResult `json:"channels,omitempty"`
}

// NewProvisionReport takes the error of the sign-in of the bot, or else the answer for each
// channel: nil for a bot that became an administrator, ErrNotBroadcast for a group.
func NewProvisionReport(at time.Time, signIn error, answers map[int64]error) ProvisionReport {
	report := ProvisionReport{At: at.UTC(), Channels: make(map[int64]ChannelResult, len(answers))}
	if signIn != nil {
		result := channelResult(report.At, signIn)
		report.SignIn = &result
	}
	for channelID, err := range answers {
		if errors.Is(err, telegramstore.ErrNotBroadcast) {
			report.Channels[channelID] = ChannelResult{State: ChannelAdministrator, At: report.At, Group: true}
			continue
		}
		if err != nil {
			err = fmt.Errorf("%w: %w", ErrInvite, err)
		}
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
	reason := classify(lastError)
	for _, match := range telegramCode.FindAllStringSubmatch(lastError, -1) {
		if classify(match[1]) == reason {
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
	// For an answer without a known reason: where to look.
	AdviceCheckChannels Advice = "check_channels"
	AdviceTryAgain      Advice = "try_again"
)

// freshAdminLimit is the longest time for which Telegram keeps a new sign-in from changing admins.
const freshAdminLimit = 48 * time.Hour

// Failure is one answer that a bot failed with: reason, code and advice belong together.
type Failure struct {
	Reason FailureReason // empty without a failure
	Error  string
	At     time.Time
	JobID  int64 // of the run that got the answer, 0 for a transfer
	Advice Advice
	Until  time.Time // end of a wait that Telegram named
}

// LastFailure returns the last finished answer. RecordBotProvision and the marks of the transfers
// keep last_error at least as new as the report, so an error that the report does not have is newer.
func LastFailure(row *sqlcgen.Bot, report ProvisionReport, now time.Time) Failure {
	last := Failure{At: row.UpdatedAt.Time}
	if row.LastError.Valid {
		last.Reason, last.Error = ClassifyFailure(row.LastError.String), StoredTelegramError(row.LastError.String)
	}
	same := func(result ChannelResult) bool { return result.Reason == last.Reason && result.Error == last.Error }

	// An upload of a bot that is on clears last_error, and with it a failure of the sign-in.
	if signIn := report.SignIn; signIn != nil && (row.LastError.Valid && same(*signIn) || !row.LastError.Valid && !row.Enabled) {
		last.Reason, last.Error, last.At, last.JobID = signIn.Reason, signIn.Error, signIn.At, report.JobID
		last.Advice, last.Until = adviseSignIn(row, *signIn, true, now)
		return last
	}
	var results []ChannelResult
	for _, result := range report.Channels {
		if result.State != ChannelAdministrator && (!row.LastError.Valid || same(result)) {
			results = append(results, result)
		}
	}
	if len(results) == 0 {
		if row.LastError.Valid {
			proven := strings.HasPrefix(row.LastError.String, healthRejected)
			last.Advice, last.Until = adviseSignIn(row, ChannelResult{Reason: last.Reason, Error: last.Error}, proven, now)
		}
		return last
	}
	shown := slices.MinFunc(results, func(a, b ChannelResult) int {
		return cmp.Or(b.At.Compare(a.At), cmp.Compare(a.Reason.rank(), b.Reason.rank()), strings.Compare(a.Error, b.Error), b.RetryAt.Compare(a.RetryAt))
	})
	last.Reason, last.Error, last.At = shown.Reason, shown.Error, shown.At
	if shown.At.Equal(report.At) {
		last.JobID = report.JobID
	}
	last.Advice, last.Until = adviseChannel(shown, now)
	return last
}

// adviseSignIn is for the sign-in of the bot and for its transfers. USER_DEACTIVATED is about the
// account that asked: only a proven answer to the bot itself is about the bot. The codes for a token
// need no proof, because only bots have one.
func adviseSignIn(row *sqlcgen.Bot, answer ChannelResult, proven bool, now time.Time) (Advice, time.Time) {
	switch {
	case answer.Error == "INPUT_USER_DEACTIVATED":
		return AdviceRemove, time.Time{}
	case answer.Reason == FailureOther, answer.Reason == FailureAccountDeleted && !proven:
		return AdviceTryAgain, time.Time{}
	case !row.Enabled && answer.Reason == FailureAccountDeleted:
		return AdviceRemove, time.Time{}
	case !row.Enabled && (answer.Error == "ACCESS_TOKEN_INVALID" || answer.Error == "ACCESS_TOKEN_EXPIRED"):
		return AdviceNewToken, time.Time{}
	case answer.RetryAt.After(now):
		return AdviceWait, answer.RetryAt
	}
	return "", time.Time{}
}

func adviseChannel(answer ChannelResult, now time.Time) (Advice, time.Time) {
	switch {
	case answer.Reason == FailureOther:
		return AdviceCheckChannels, time.Time{}
	case answer.Error == "INPUT_USER_DEACTIVATED":
		return AdviceRemove, time.Time{}
	case answer.Error == "BOT_GROUPS_BLOCKED":
		return AdviceAllowGroups, time.Time{}
	case answer.RetryAt.After(now):
		return AdviceWait, answer.RetryAt
	case answer.Error == "FRESH_CHANGE_ADMINS_FORBIDDEN" && now.Before(answer.At.Add(freshAdminLimit)):
		return AdviceWait, time.Time{}
	}
	return "", time.Time{}
}

// WasOn tells a bot that the server switched off from one that never worked: only a bot that was
// switched on has its name in the database.
func WasOn(row *sqlcgen.Bot) bool {
	return strings.TrimSpace(row.Username.String) != "" || row.LastUsedAt.Valid
}
