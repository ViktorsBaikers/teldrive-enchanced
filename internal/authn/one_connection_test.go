package authn

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestLoginNeedsOneConnection(t *testing.T) {
	cipher, err := secureblob.NewWithKey(make([]byte, 32), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, disabled := range []bool{false, true} {
		user := &sqlcgen.User{UserID: 1001, Role: sqlcgen.UserRoleOwner}
		if disabled {
			user.DisabledAt = dbtypes.Time(time.Now())
		}
		pool := onepool.New(t, map[string]any{
			"UpsertUser": user, "GetUser": user,
			"CreateSession": &sqlcgen.Session{}, "CompleteTelegramLoginFlow": &sqlcgen.TelegramLoginFlow{},
		})
		s, err := NewService(pool, cipher, struct{ TelegramLogin }{}, Config{
			SigningKey: strings.Repeat("k", 32), Issuer: "test", AccessTokenTTL: time.Minute, RefreshTokenTTL: time.Hour, LoginFlowTTL: time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		conn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		result, err := s.completeLogin(ctx, conn, uuid.New(), LoginStep{User: &TelegramUser{ID: 1001}, Session: []byte("session")})
		switch {
		case disabled && !errors.Is(err, ErrInvalidCredential):
			t.Errorf("login of a disabled user = %v", err)
		case !disabled && (err != nil || result.Tokens.AccessToken == ""):
			t.Errorf("login = %v", err)
		}
	}
}
