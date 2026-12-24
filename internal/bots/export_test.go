package bots

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
)

type storedTokens []*sqlcgen.ListBotTokensRow

func (rows storedTokens) ListBotTokens(context.Context) ([]*sqlcgen.ListBotTokensRow, error) {
	return rows, nil
}

func TestExportTokens(t *testing.T) {
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{2}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var stored storedTokens
	want := map[int64][]string{}
	for i := range int64(50) {
		user := int64(1001)
		if i >= 48 {
			user = 1002
		}
		token := fmt.Sprintf("%d:secret-%d", 10_000+i, i)
		sealed, err := cipher.Seal("bot-token", []byte(token))
		if err != nil {
			t.Fatal(err)
		}
		stored = append(stored, &sqlcgen.ListBotTokensRow{UserID: user, BotID: 10_000 + i, TokenCiphertext: sealed})
		want[user] = append(want[user], token)
	}
	for name, test := range map[string]struct {
		stored storedTokens
		user   int64
		want   []string
	}{
		"only user":  {stored[:48], 0, want[1001]},
		"named user": {stored, 1002, want[1002]},
	} {
		if got, err := ExportTokens(t.Context(), test.stored, cipher, test.user); err != nil || !slices.Equal(got, test.want) {
			t.Errorf("%s: %d tokens, %v; want %d", name, len(got), err, len(test.want))
		}
	}

	otherKey, err := secureblob.NewWithKey(bytes.Repeat([]byte{3}, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		stored storedTokens
		cipher *secureblob.Cipher
		user   int64
		want   error
	}{
		"bots of two users":    {stored, cipher, 0, ErrInvalidInput},
		"user without bots":    {stored, cipher, 7, ErrNotFound},
		"no bots":              {nil, cipher, 0, ErrNotFound},
		"data key is not ours": {stored[:48], otherKey, 0, secureblob.ErrInvalidCiphertext},
	} {
		got, err := ExportTokens(t.Context(), test.stored, test.cipher, test.user)
		if !errors.Is(err, test.want) || got != nil || strings.Contains(fmt.Sprint(err), "secret") {
			t.Errorf("%s: %d tokens, %v; want %v", name, len(got), err, test.want)
		}
	}
}
