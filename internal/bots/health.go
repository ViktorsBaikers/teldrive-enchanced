package bots

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/logging"
)

// healthRejected starts the stored error of a bot that failed its own sign-in at the health check.
const healthRejected = "Telegram bot token revoked or account deactivated"

type HealthVerifier interface {
	VerifyHealth(context.Context, *sqlcgen.Bot) (Identity, error)
}

// TokenRejected tells whether the answer to the sign-in of a bot ends its work for good. The same
// answer to another request can be about the account that sent it.
func TokenRejected(verifyErr error) bool {
	return tgerr.Is(verifyErr, "ACCESS_TOKEN_INVALID", "ACCESS_TOKEN_EXPIRED", "USER_DEACTIVATED", "USER_DEACTIVATED_BAN")
}

// RejectedError is what the row of a bot keeps of a rejected sign-in. The text of the error may contain a token.
func RejectedError(verifyErr error) string {
	return healthRejected + ": rpc error code 401: " + TelegramError(verifyErr)
}

// LogDisabled reports a bot that was switched off. The text of cause stays out: it may contain a token.
func LogDisabled(ctx context.Context, userID, botID int64, cause error, attrs ...slog.Attr) {
	attrs = append([]slog.Attr{slog.Int64("user_id", userID), slog.Int64("bot_id", botID)}, attrs...)
	slog.LogAttrs(ctx, slog.LevelWarn, "telegram.bot_disabled", append(attrs, logging.ErrorAttrs(cause)...)...)
}

// CheckHealth checks the bot without activating or reprovisioning it.
// Session-aware gateways reuse saved authorization before trying the token.
func (s *Service) CheckHealth(ctx context.Context, userID, botID int64) error {
	row, err := s.Get(ctx, userID, botID)
	if errors.Is(err, ErrNotFound) {
		return nil // Deleted after the sweep listed it.
	}
	if err != nil {
		return err
	}
	if !row.Enabled {
		return nil
	}
	var identity Identity
	var verifyErr error
	if verifier, ok := s.verifier.(HealthVerifier); ok {
		identity, verifyErr = verifier.VerifyHealth(ctx, row)
	} else {
		token, err := s.cipher.Open("bot-token", row.TokenCiphertext)
		if err != nil {
			return errors.New("bot health check could not decrypt token")
		}
		identity, verifyErr = s.verifier.Verify(ctx, string(token))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if verifyErr == nil {
		if identity.ID != botID {
			return ErrNotBot
		}
		if name := nonEmpty(identity.Username); name != nil {
			if _, err := s.queries.UpdateBotUsername(ctx, sqlcgen.UpdateBotUsernameParams{
				Username: dbtypes.Text(*name), UserID: userID, BotID: botID,
			}); err != nil {
				return fmt.Errorf("store bot username: %w", err)
			}
		}
		return nil
	}
	if !TokenRejected(verifyErr) {
		slog.LogAttrs(ctx, slog.LevelWarn, "telegram.bot_check_inconclusive", append([]slog.Attr{
			slog.Int64("user_id", userID), slog.Int64("bot_id", botID),
		}, logging.ErrorAttrs(verifyErr)...)...)
		// Do not persist or propagate verifier messages: they may contain tokens.
		return errors.New("bot health check inconclusive")
	}
	disabled, err := s.queries.DisableUnhealthyBot(ctx, sqlcgen.DisableUnhealthyBotParams{
		LastError: RejectedError(verifyErr),
		UserID:    userID, BotID: botID, TokenCiphertext: row.TokenCiphertext,
	})
	if err != nil {
		return fmt.Errorf("disable unhealthy bot: %w", err)
	}
	if disabled > 0 {
		LogDisabled(ctx, userID, botID, verifyErr)
	}
	return nil
}
