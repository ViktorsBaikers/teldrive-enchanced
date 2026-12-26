package bots

import (
	"errors"
	"slices"
	"strings"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// FailureReason names the cause of a stored bot error. The text itself can contain usernames,
// channel IDs and whatever a dependency put into its error, so only these names leave the server.
type FailureReason string

const (
	FailureTokenRejected       FailureReason = "token_rejected"
	FailureAccountDeleted      FailureReason = "account_deleted"
	FailureGroupsBlocked       FailureReason = "groups_blocked"
	FailureRemovedFromChannel  FailureReason = "removed_from_channel"
	FailureTooManyChannels     FailureReason = "too_many_channels"
	FailureTooManyAdmins       FailureReason = "too_many_admins"
	FailureAdminRightsMissing  FailureReason = "admin_rights_missing"
	FailureAdminChangeTooEarly FailureReason = "admin_change_too_early"
	FailureChannelUnavailable  FailureReason = "channel_unavailable"
	FailureRateLimited         FailureReason = "rate_limited"
	FailureSignedOut           FailureReason = "signed_out"
	FailureConnection          FailureReason = "connection_failed"
	FailureDatabase            FailureReason = "database_failed"
	FailureOwnerAccount        FailureReason = "owner_account"
	FailureOther               FailureReason = "other"
)

// ErrInvite marks an error of the account of the owner while it added a bot to channels.
var ErrInvite = errors.New("bot not added to every channel")

// The other marks are in errors that servers before ErrInvite stored.
var ownerRequests = []string{ErrInvite.Error(), " as admin in channel ", "resolve Telegram bot "}

// A bot that failed in several channels has several errors in one text: the first match wins, so
// causes that need the owner come before those that pass on their own.
var failureMarks = []struct {
	reason FailureReason
	marks  []string
}{
	{FailureOwnerAccount, nil}, // see ClassifyFailure
	{FailureAccountDeleted, []string{"USER_DEACTIVATED"}},
	{FailureTokenRejected, []string{"ACCESS_TOKEN_EXPIRED", "ACCESS_TOKEN_INVALID", "token revoked", ErrNotBot.Error()}},
	{FailureGroupsBlocked, []string{"BOT_GROUPS_BLOCKED"}},
	{FailureRemovedFromChannel, []string{"USER_KICKED"}},
	{FailureTooManyChannels, []string{"USER_CHANNELS_TOO_MUCH"}},
	{FailureTooManyAdmins, []string{"ADMINS_TOO_MUCH", "BOTS_TOO_MUCH"}},
	{FailureAdminChangeTooEarly, []string{"FRESH_CHANGE_ADMINS_FORBIDDEN"}},
	{FailureAdminRightsMissing, []string{"CHAT_ADMIN_REQUIRED", "RIGHT_FORBIDDEN", "CHAT_WRITE_FORBIDDEN", "USER_NOT_PARTICIPANT"}},
	{FailureChannelUnavailable, []string{"CHANNEL_PRIVATE", "CHANNEL_INVALID", telegramstore.ErrInvalidChannel.Error()}},
	{FailureSignedOut, []string{"AUTH_KEY_UNREGISTERED", "AUTH_KEY_DUPLICATED", "SESSION_REVOKED", "SESSION_EXPIRED", new(telegramstore.LoginLostError).Error()}},
	{FailureRateLimited, []string{"FLOOD_WAIT", "FLOOD_PREMIUM_WAIT", "PEER_FLOOD"}},
	// Before the network: PostgreSQL can be the one that refused the connection.
	{FailureDatabase, []string{"SQLSTATE ", "failed to connect to `", "conn closed", "closed pool"}},
	{FailureConnection, []string{
		"could not connect to Telegram", "deadline exceeded", "connection refused", "connection reset", "i/o timeout", "no such host", "network is unreachable",
		"broken pipe", "EOF", "use of closed network connection", "no route to host", "TLS handshake", "connection dead", "engine was closed", "engine closed",
	}},
}

func ClassifyFailure(lastError string) FailureReason {
	reason := classify(lastError)
	// The account of the owner adds a bot, so an answer about the sender of that request is not about
	// the bot. INPUT_USER_DEACTIVATED is.
	if reason == FailureAccountDeleted && !strings.Contains(lastError, "INPUT_USER_DEACTIVATED") &&
		slices.ContainsFunc(ownerRequests, func(mark string) bool { return strings.Contains(lastError, mark) }) {
		return FailureOwnerAccount
	}
	return reason
}

func classify(lastError string) FailureReason {
	for _, failure := range failureMarks {
		for _, mark := range failure.marks {
			if strings.Contains(lastError, mark) {
				return failure.reason
			}
		}
	}
	return FailureOther
}

// rank is the place of the reason in failureMarks.
func (r FailureReason) rank() int {
	for i, failure := range failureMarks {
		if failure.reason == r {
			return i
		}
	}
	return len(failureMarks)
}
