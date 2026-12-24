package bots

import (
	"context"
	"fmt"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
)

type TokenLister interface {
	ListBotTokens(context.Context) ([]*sqlcgen.ListBotTokensRow, error)
}

// ExportTokens returns the tokens of all bots of one user, disabled ones too. The user may be 0
// if only one user has bots. Its errors hold no token.
func ExportTokens(ctx context.Context, lister TokenLister, cipher *secureblob.Cipher, userID int64) ([]string, error) {
	rows, err := lister.ListBotTokens(ctx)
	if err != nil {
		return nil, fmt.Errorf("list bots: %w", err)
	}
	if userID == 0 && len(rows) > 0 {
		userID = rows[0].UserID
		if other := rows[len(rows)-1].UserID; other != userID {
			return nil, fmt.Errorf("%w: more than one user has bots, for example %d and %d; name one with --user", ErrInvalidInput, userID, other)
		}
	}
	var tokens []string
	for _, row := range rows {
		if row.UserID != userID {
			continue
		}
		token, err := cipher.Open("bot-token", row.TokenCiphertext)
		if err != nil {
			return nil, fmt.Errorf("decrypt the token of bot %d, is security.data-key the one of this database: %w", row.BotID, err)
		}
		tokens = append(tokens, string(token))
	}
	if len(tokens) == 0 {
		return nil, ErrNotFound
	}
	return tokens, nil
}
