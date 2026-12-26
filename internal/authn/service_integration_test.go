//go:build integration

package authn

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
	"github.com/tgdrive/teldrive/v2/internal/testutil/querytrace"
)

func TestLoginRefreshAPIKeyAndLogoutAgainstRealPostgres(t *testing.T) {
	db := testpostgres.New(t)
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{5}, 32), bytes.NewReader(bytes.Repeat([]byte{9}, 24*20)))
	if err != nil {
		t.Fatal(err)
	}
	gateway := &fakeTelegramLogin{}
	service, err := NewService(db.Pool, cipher, gateway, Config{
		SigningKey: "0123456789abcdef0123456789abcdef", Issuer: "test",
		AccessTokenTTL: time.Hour, RefreshTokenTTL: 24 * time.Hour, LoginFlowTTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	service.random = bytes.NewReader(bytes.Join([][]byte{bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{8}, 32), bytes.Repeat([]byte{9}, 32), bytes.Repeat([]byte{10}, 32), bytes.Repeat([]byte{11}, 32)}, nil))
	testNow := time.Now().UTC()
	service.now = func() time.Time { return testNow }
	ctx := context.Background()

	flow, err := service.StartLogin(ctx, "+15551234567")
	if err != nil {
		t.Fatalf("StartLogin() error = %v", err)
	}
	if _, err := service.VerifyCode(ctx, uuid.New(), "12345"); !errors.Is(err, ErrFlowNotFound) {
		t.Fatalf("unknown flow error = %v", err)
	}
	if flow.ID == uuid.Nil || flow.PasswordRequired {
		t.Fatalf("flow = %#v", flow)
	}
	expiredFlow, err := service.StartLogin(ctx, "+15557654321")
	if err != nil {
		t.Fatalf("StartLogin(expired) error = %v", err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE telegram_login_flows SET expires_at=now()-interval '1 minute' WHERE id=$1", expiredFlow.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := service.VerifyCode(ctx, expiredFlow.ID, "12345"); !errors.Is(err, ErrFlowNotFound) {
		t.Fatalf("expired flow error = %v", err)
	}
	pending, err := service.VerifyCode(ctx, flow.ID, "12345")
	if err != nil {
		t.Fatalf("VerifyCode() error = %v", err)
	}
	if pending.Flow == nil || !pending.Flow.PasswordRequired || pending.Tokens != nil {
		t.Fatalf("pending result = %#v", pending)
	}
	completed, err := service.VerifyPassword(ctx, flow.ID, "correct horse battery staple")
	if err != nil {
		t.Fatalf("VerifyPassword() error = %v", err)
	}
	if completed.Tokens == nil || completed.Tokens.AccessToken == "" || completed.Tokens.RefreshToken == "" {
		t.Fatalf("completed result = %#v", completed)
	}

	identity, err := service.AuthenticateBearer(ctx, completed.Tokens.AccessToken)
	if err != nil {
		t.Fatalf("AuthenticateBearer() error = %v", err)
	}
	if identity.UserID != 1001 || identity.SessionID == uuid.Nil || identity.Source != "bearer" || !containsRole(identity.Roles, "owner") {
		t.Fatalf("identity = %#v", identity)
	}
	user, err := service.GetUser(ctx, 1001)
	if err != nil || user.UserID != 1001 || !user.Premium || user.Role != sqlcgen.UserRoleOwner {
		t.Fatalf("GetUser() = %#v, %v", user, err)
	}

	secondSessionID := uuid.New()
	if _, err := service.queries.CreateSession(ctx, sqlcgen.CreateSessionParams{
		ID: dbtypes.UUID(secondSessionID), UserID: 1001,
		TelegramSession:  []byte("encrypted-second-session"),
		RefreshTokenHash: bytes.Repeat([]byte{42}, 32),
		ExpiresAt:        dbtypes.Time(testNow.Add(12 * time.Hour)),
	}); err != nil {
		t.Fatalf("create second session: %v", err)
	}
	sessions, err := service.ListSessions(ctx, ListSessionsInput{UserID: 1001, Limit: 10})
	if err != nil || len(sessions) != 2 {
		t.Fatalf("ListSessions() = %#v, %v", sessions, err)
	}
	firstSessionID, _ := dbtypes.GoogleUUID(sessions[0].ID)
	firstSessionTime := sessions[0].CreatedAt.Time
	nextSessions, err := service.ListSessions(ctx, ListSessionsInput{
		UserID: 1001, AfterID: &firstSessionID, AfterCreatedAt: &firstSessionTime, Limit: 1,
	})
	if err != nil || len(nextSessions) != 1 {
		t.Fatalf("ListSessions(next) = %#v, %v", nextSessions, err)
	}
	if err := service.RevokeSession(ctx, 1001, secondSessionID); err != nil {
		t.Fatalf("RevokeSession() error = %v", err)
	}
	if err := service.RevokeSession(ctx, 1001, secondSessionID); err != nil {
		t.Fatalf("idempotent RevokeSession() error = %v", err)
	}
	sessions, err = service.ListSessions(ctx, ListSessionsInput{UserID: 1001, Limit: 10})
	if err != nil || len(sessions) != 1 {
		t.Fatalf("ListSessions(after revoke) = %#v, %v", sessions, err)
	}
	if err := service.RevokeSession(ctx, 2002, secondSessionID); !errors.Is(err, ErrSessionNotFound) {
		t.Fatalf("cross-user RevokeSession() error = %v", err)
	}
	renewed, err := service.RenewAccess(ctx, completed.Tokens.RefreshToken)
	if err != nil || renewed.AccessToken == "" || renewed.ExpiresIn <= 0 {
		t.Fatalf("RenewAccess() = %#v, %v", renewed, err)
	}
	renewedIdentity, err := service.AuthenticateBearer(ctx, renewed.AccessToken)
	if err != nil || renewedIdentity.UserID != 1001 || renewedIdentity.SessionID != identity.SessionID {
		t.Fatalf("renewed access identity = %#v, %v", renewedIdentity, err)
	}

	rotated, err := service.Refresh(ctx, completed.Tokens.RefreshToken)
	if err != nil {
		t.Fatalf("Refresh() error = %v", err)
	}
	if rotated.RefreshToken == completed.Tokens.RefreshToken {
		t.Fatal("refresh token was not rotated")
	}
	if _, err := service.Refresh(ctx, completed.Tokens.RefreshToken); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("old refresh token error = %v", err)
	}

	expires := service.now().Add(time.Hour)
	createdKey, err := service.CreateAPIKey(ctx, 1001, "automation", &expires)
	if err != nil {
		t.Fatalf("CreateAPIKey() error = %v", err)
	}
	if !strings.HasPrefix(createdKey.Secret, "tdk_") {
		t.Fatalf("API key = %q", createdKey.Secret)
	}
	apiIdentity, err := service.AuthenticateAPIKey(ctx, createdKey.Secret)
	if err != nil || apiIdentity.UserID != 1001 || apiIdentity.Source != "api_key" {
		t.Fatalf("API key identity = %#v, %v", apiIdentity, err)
	}
	secondKey, err := service.CreateAPIKey(ctx, 1001, "second", nil)
	if err != nil {
		t.Fatalf("CreateAPIKey(second) error = %v", err)
	}
	defaultKeys, err := service.ListAPIKeys(ctx, ListAPIKeysInput{UserID: 1001})
	if err != nil || len(defaultKeys) != 0 {
		t.Fatalf("ListAPIKeys(zero limit) = %#v, %v", defaultKeys, err)
	}
	keys, err := service.ListAPIKeys(ctx, ListAPIKeysInput{UserID: 1001, Limit: 10})
	if err != nil || len(keys) != 2 {
		t.Fatalf("ListAPIKeys() = %#v, %v", keys, err)
	}
	page, err := service.ListAPIKeys(ctx, ListAPIKeysInput{UserID: 1001, Limit: 1})
	if err != nil || len(page) != 1 {
		t.Fatalf("ListAPIKeys(page) = %#v, %v", page, err)
	}
	pageID, _ := dbtypes.GoogleUUID(page[0].ID)
	pageTime := page[0].CreatedAt.Time
	nextPage, err := service.ListAPIKeys(ctx, ListAPIKeysInput{UserID: 1001, AfterID: &pageID, AfterCreatedAt: &pageTime, Limit: 500})
	if err != nil || len(nextPage) != 1 {
		t.Fatalf("ListAPIKeys(next) = %#v, %v", nextPage, err)
	}
	keyID, _ := dbtypes.GoogleUUID(createdKey.Row.ID)
	if err := service.RevokeAPIKey(ctx, 1001, keyID); err != nil {
		t.Fatalf("RevokeAPIKey() error = %v", err)
	}
	if _, err := service.AuthenticateAPIKey(ctx, createdKey.Secret); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("revoked API key error = %v", err)
	}
	if remaining, err := service.ListAPIKeys(ctx, ListAPIKeysInput{UserID: 1001, Limit: 100}); err != nil || len(remaining) != 1 || remaining[0].ID == createdKey.Row.ID {
		t.Fatalf("ListAPIKeys(after revoke) = %#v, %v", remaining, err)
	}
	secondKeyID, _ := dbtypes.GoogleUUID(secondKey.Row.ID)
	if err := service.RevokeAPIKey(ctx, 1001, secondKeyID); err != nil {
		t.Fatalf("RevokeAPIKey(second) error = %v", err)
	}

	if err := service.Logout(ctx, identity); err != nil {
		t.Fatalf("Logout() error = %v", err)
	}
	if _, err := service.AuthenticateBearer(ctx, completed.Tokens.AccessToken); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("logged out bearer error = %v", err)
	}

	var phoneCiphertext, stateCiphertext, sessionCiphertext []byte
	if err := db.Pool.QueryRow(ctx, "SELECT phone_number_ciphertext, telegram_state_ciphertext FROM telegram_login_flows WHERE id=$1", flow.ID).Scan(&phoneCiphertext, &stateCiphertext); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, "SELECT telegram_session FROM sessions WHERE user_id=1001").Scan(&sessionCiphertext); err != nil {
		t.Fatal(err)
	}
	for name, ciphertext := range map[string][]byte{"phone": phoneCiphertext, "state": stateCiphertext, "session": sessionCiphertext} {
		if bytes.Contains(ciphertext, []byte("+15551234567")) || bytes.Contains(ciphertext, []byte("password-state")) || bytes.Contains(ciphertext, []byte("authorized-session")) {
			t.Fatalf("%s ciphertext leaked plaintext: %q", name, ciphertext)
		}
	}
	if gateway.startCalls != 2 || gateway.codeCalls != 1 || gateway.passwordCalls != 1 || gateway.active != 0 {
		t.Fatalf("gateway calls/active = start %d code %d password %d active %d", gateway.startCalls, gateway.codeCalls, gateway.passwordCalls, gateway.active)
	}
}

func TestQRLoginResumesAcrossServiceInstancesAndEnforcesAllowlist(t *testing.T) {
	db := testpostgres.New(t)
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{6}, 32), bytes.NewReader(bytes.Repeat([]byte{8}, 24*20)))
	if err != nil {
		t.Fatal(err)
	}
	gateway := &fakeQRLogin{username: "alloweduser"}
	cfg := Config{
		SigningKey: "0123456789abcdef0123456789abcdef", Issuer: "test",
		AllowedUsers: []string{"@AllowedUser"}, AccessTokenTTL: time.Hour,
		RefreshTokenTTL: 24 * time.Hour, LoginFlowTTL: 10 * time.Minute,
	}
	first, err := NewService(db.Pool, cipher, gateway, cfg)
	if err != nil {
		t.Fatal(err)
	}
	first.random = bytes.NewReader(bytes.Repeat([]byte{12}, 64))
	flow, err := first.StartQR(context.Background())
	if err != nil {
		t.Fatalf("StartQR() error = %v", err)
	}
	if flow.ID == uuid.Nil || flow.QRURL != "tg://login?token=first" || flow.PasswordRequired {
		t.Fatalf("StartQR() = %#v", flow)
	}

	// A new service instance proves the flow is resumed from PostgreSQL rather
	// than process-local state.
	second, err := NewService(db.Pool, cipher, gateway, cfg)
	if err != nil {
		t.Fatal(err)
	}
	second.random = bytes.NewReader(bytes.Repeat([]byte{13}, 64))
	pending, err := second.PollQR(context.Background(), flow.ID)
	if err != nil {
		t.Fatalf("PollQR(pending) error = %v", err)
	}
	if pending.QRFlow == nil || pending.QRFlow.QRURL != "tg://login?token=second" || pending.Tokens != nil {
		t.Fatalf("PollQR(pending) = %#v", pending)
	}
	completed, err := second.PollQR(context.Background(), flow.ID)
	if err != nil {
		t.Fatalf("PollQR(completed) error = %v", err)
	}
	if completed.Tokens == nil || completed.Tokens.AccessToken == "" || completed.Tokens.RefreshToken == "" {
		t.Fatalf("PollQR(completed) = %#v", completed)
	}

	var method string
	var phone []byte
	var state []byte
	if err := db.Pool.QueryRow(context.Background(), `
SELECT method::text, phone_number_ciphertext, telegram_state_ciphertext
FROM telegram_login_flows WHERE id=$1`, flow.ID).Scan(&method, &phone, &state); err != nil {
		t.Fatal(err)
	}
	if method != "qr" || phone != nil || bytes.Contains(state, []byte("qr-state")) {
		t.Fatalf("persisted QR flow method=%q phone=%q state=%q", method, phone, state)
	}

	blockedGateway := &fakeQRLogin{username: "blockeduser", completeOnFirstPoll: true}
	blocked, err := NewService(db.Pool, cipher, blockedGateway, cfg)
	if err != nil {
		t.Fatal(err)
	}
	blockedFlow, err := blocked.StartQR(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blocked.PollQR(context.Background(), blockedFlow.ID); !errors.Is(err, ErrUserNotAllowed) {
		t.Fatalf("blocked PollQR() error = %v", err)
	}
	var blockedSessions int
	if err := db.Pool.QueryRow(context.Background(), "SELECT count(*) FROM sessions WHERE user_id=$1", int64(2002)).Scan(&blockedSessions); err != nil {
		t.Fatal(err)
	}
	if blockedSessions != 0 {
		t.Fatalf("blocked user sessions = %d", blockedSessions)
	}
}

type fakeTelegramLogin struct {
	mu            sync.Mutex
	startCalls    int
	codeCalls     int
	passwordCalls int
	active        int
}

func (f *fakeTelegramLogin) Start(context.Context, string) (LoginStep, error) {
	f.mu.Lock()
	f.startCalls++
	f.active++
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.active--; f.mu.Unlock() }()
	return LoginStep{State: []byte("code-state")}, nil
}

func (f *fakeTelegramLogin) StartQR(context.Context) (LoginStep, error) {
	return LoginStep{}, ErrLoginStateInvalid
}

func (f *fakeTelegramLogin) PollQR(context.Context, []byte) (LoginStep, error) {
	return LoginStep{}, ErrLoginStateInvalid
}
func (f *fakeTelegramLogin) VerifyCode(context.Context, string, []byte, string) (LoginStep, error) {
	f.mu.Lock()
	f.codeCalls++
	f.active++
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.active--; f.mu.Unlock() }()
	return LoginStep{State: []byte("password-state"), PasswordRequired: true}, nil
}

func (f *fakeTelegramLogin) VerifyPassword(context.Context, []byte, string) (LoginStep, error) {
	f.mu.Lock()
	f.passwordCalls++
	f.active++
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.active--; f.mu.Unlock() }()
	return LoginStep{
		User:    &TelegramUser{ID: 1001, DisplayName: "Test User", Username: "testuser", Premium: true},
		Session: []byte("authorized-session"),
	}, nil
}

type fakeQRLogin struct {
	mu                  sync.Mutex
	polls               int
	username            string
	completeOnFirstPoll bool
}

func TestQRPasswordRequiredSurvivesConcurrentAndRepeatedPolls(t *testing.T) {
	db := testpostgres.New(t)
	ctx := context.Background()
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{6}, 32), bytes.NewReader(bytes.Repeat([]byte{8}, 24*20)))
	if err != nil {
		t.Fatal(err)
	}
	gateway := &passwordQRLogin{}
	cfg := Config{
		SigningKey: "0123456789abcdef0123456789abcdef", Issuer: "test",
		AccessTokenTTL: time.Hour, RefreshTokenTTL: 24 * time.Hour, LoginFlowTTL: 10 * time.Minute,
	}
	first, err := NewService(db.Pool, cipher, gateway, cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewService(db.Pool, cipher, gateway, cfg)
	if err != nil {
		t.Fatal(err)
	}
	flow, err := first.StartQR(ctx)
	if err != nil {
		t.Fatal(err)
	}
	type pollResult struct {
		result *VerifyResult
		err    error
	}
	results := make(chan pollResult, 2)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, service := range []*Service{first, second} {
		wg.Go(func() {
			<-start
			result, err := service.PollQR(ctx, flow.ID)
			results <- pollResult{result, err}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	for poll := range results {
		if poll.err != nil {
			t.Fatal(poll.err)
		}
		if poll.result.QRFlow == nil || !poll.result.QRFlow.PasswordRequired || poll.result.QRFlow.ID != flow.ID {
			t.Fatalf("concurrent poll result = %#v", poll.result)
		}
	}
	for range 3 {
		result, err := second.PollQR(ctx, flow.ID)
		if err != nil || result.QRFlow == nil || !result.QRFlow.PasswordRequired {
			t.Fatalf("repeated poll = %#v, %v", result, err)
		}
	}
	if gateway.polls != 1 {
		t.Fatalf("Telegram polls = %d, want only the initial poll", gateway.polls)
	}
	row, err := sqlcgen.New(db.Pool).GetTelegramLoginFlow(ctx, dbtypes.UUID(flow.ID))
	if err != nil {
		t.Fatal(err)
	}
	state, err := cipher.Open("login-state", row.TelegramStateCiphertext)
	if err != nil || !row.PasswordRequired || string(state) != "qr-password-state" {
		t.Fatalf("persisted password state = %q, required=%v, err=%v", state, row.PasswordRequired, err)
	}
	if _, err := second.VerifyPassword(ctx, flow.ID, "wrong"); !errors.Is(err, ErrPasswordInvalid) {
		t.Fatalf("wrong password error = %v", err)
	}
	completed, err := second.VerifyPassword(ctx, flow.ID, "correct-password")
	if err != nil {
		t.Fatal(err)
	}
	if completed.Tokens == nil {
		t.Fatal("password verification did not create a session")
	}
	identity, err := second.AuthenticateBearer(ctx, completed.Tokens.AccessToken)
	if err != nil || identity.UserID != 1001 {
		t.Fatalf("session identity = %#v, err=%v", identity, err)
	}
}

type passwordQRLogin struct{ fakeQRLogin }

func (f *passwordQRLogin) PollQR(context.Context, []byte) (LoginStep, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls++
	if f.polls == 1 {
		return LoginStep{State: []byte("qr-password-state"), PasswordRequired: true}, nil
	}
	// A consumed QR token must not overwrite the state needed for password verification.
	return LoginStep{State: []byte("consumed-qr-state"), QRURL: "tg://login?token=consumed"}, nil
}

func (f *passwordQRLogin) VerifyPassword(_ context.Context, state []byte, password string) (LoginStep, error) {
	if string(state) != "qr-password-state" {
		return LoginStep{}, ErrLoginStateInvalid
	}
	if password != "correct-password" {
		return LoginStep{}, ErrPasswordInvalid
	}
	return LoginStep{
		User:    &TelegramUser{ID: 1001, DisplayName: "QR User", Username: "qruser"},
		Session: []byte("qr-authorized-session"),
	}, nil
}

func (f *fakeQRLogin) Start(context.Context, string) (LoginStep, error) {
	return LoginStep{}, ErrLoginStateInvalid
}

func (f *fakeQRLogin) VerifyCode(context.Context, string, []byte, string) (LoginStep, error) {
	return LoginStep{}, ErrLoginStateInvalid
}

func (f *fakeQRLogin) VerifyPassword(context.Context, []byte, string) (LoginStep, error) {
	return LoginStep{}, ErrLoginStateInvalid
}

func (f *fakeQRLogin) StartQR(context.Context) (LoginStep, error) {
	return LoginStep{
		State: []byte("qr-state-first"), QRURL: "tg://login?token=first",
		QRExpiresAt: time.Now().UTC().Add(time.Minute),
	}, nil
}

func (f *fakeQRLogin) PollQR(context.Context, []byte) (LoginStep, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.polls++
	if !f.completeOnFirstPoll && f.polls == 1 {
		return LoginStep{
			State: []byte("qr-state-second"), QRURL: "tg://login?token=second",
			QRExpiresAt: time.Now().UTC().Add(time.Minute),
		}, nil
	}
	userID := int64(1001)
	if f.username == "blockeduser" {
		userID = 2002
	}
	return LoginStep{
		User:    &TelegramUser{ID: userID, DisplayName: "QR User", Username: f.username},
		Session: []byte("qr-authorized-session"),
	}, nil
}

func containsRole(roles []string, target string) bool {
	return slices.Contains(roles, target)
}

func newTracedSession(t *testing.T) (*testpostgres.Database, *Service, *querytrace.Counter, uuid.UUID, string) {
	t.Helper()
	db := testpostgres.New(t)
	ctx := context.Background()
	cipher, err := secureblob.NewWithKey(bytes.Repeat([]byte{6}, 32), bytes.NewReader(nil))
	if err != nil {
		t.Fatal(err)
	}
	tracer := &querytrace.Counter{}
	config := db.Pool.Config()
	config.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	service, err := NewService(pool, cipher, &fakeTelegramLogin{}, Config{
		SigningKey: "0123456789abcdef0123456789abcdef", Issuer: "test",
		AccessTokenTTL: time.Hour, RefreshTokenTTL: 24 * time.Hour, LoginFlowTTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users (user_id, role) VALUES (1001, 'user'), (2002, 'user')"); err != nil {
		t.Fatal(err)
	}
	sessionID := uuid.New()
	if _, err := service.queries.CreateSession(ctx, sqlcgen.CreateSessionParams{
		ID: dbtypes.UUID(sessionID), UserID: 1001, TelegramSession: []byte("x"),
		RefreshTokenHash: hashToken("refresh"), ExpiresAt: dbtypes.Time(time.Now().Add(time.Hour)),
	}); err != nil {
		t.Fatal(err)
	}
	token, err := service.issueAccessToken(ctx, 1001, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	tracer.Take()
	return db, service, tracer, sessionID, token
}

func TestBearerAuthenticationQueryCount(t *testing.T) {
	db, service, tracer, sessionID, token := newTracedSession(t)
	ctx := context.Background()
	now := time.Now()
	service.now = func() time.Time { return now }
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	wantCounts := func(want map[string]int) {
		t.Helper()
		if got := tracer.Take(); !maps.Equal(got, want) {
			t.Fatalf("statements = %v, want %v", got, want)
		}
	}

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			identity, err := service.AuthenticateBearer(ctx, token)
			if err != nil || identity.UserID != 1001 || identity.SessionID != sessionID || identity.Source != "bearer" || !slices.Equal(identity.Roles, []string{"user"}) {
				t.Errorf("AuthenticateBearer() = %#v, %v", identity, err)
			}
		})
	}
	wg.Wait()
	wantCounts(map[string]int{"GetActiveSessionWithUser": 10, "TouchSession": 1})

	now = now.Add(apiKeyTouchInterval)
	exec("UPDATE sessions SET last_used_at = now() - interval '1 hour'")
	exec("UPDATE users SET role = 'admin' WHERE user_id = 1001")
	identity, err := service.AuthenticateBearer(ctx, token)
	if err != nil || !slices.Equal(identity.Roles, []string{"user", "admin"}) {
		t.Fatalf("role must come from the user row: %#v, %v", identity, err)
	}
	wantCounts(map[string]int{"GetActiveSessionWithUser": 1, "TouchSession": 1})
	var recent bool
	if err := db.Pool.QueryRow(ctx, "SELECT last_used_at > now() - interval '1 minute' FROM sessions WHERE id = $1", sessionID).Scan(&recent); err != nil || !recent {
		t.Fatalf("last_used_at was not refreshed: %v, %v", recent, err)
	}

	foreign, err := service.issueAccessToken(ctx, 2002, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	unknown, err := service.issueAccessToken(ctx, 1001, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	tracer.Take()
	rejected := func(name, token string) {
		t.Helper()
		if identity, err := service.AuthenticateBearer(ctx, token); !errors.Is(err, ErrInvalidCredential) || identity.UserID != 0 {
			t.Fatalf("%s: AuthenticateBearer() = %#v, %v", name, identity, err)
		}
		wantCounts(map[string]int{"GetActiveSessionWithUser": 1})
	}
	accepted := func() {
		t.Helper()
		if _, err := service.AuthenticateBearer(ctx, token); err != nil {
			t.Fatal(err)
		}
		tracer.Take()
	}
	rejected("session of another user", foreign)
	rejected("unknown session", unknown)
	exec("UPDATE sessions SET revoked_at = now()")
	rejected("revoked session", token)
	exec("UPDATE sessions SET revoked_at = NULL")
	accepted()
	exec("UPDATE users SET disabled_at = now() WHERE user_id = 1001")
	rejected("disabled user", token)
	exec("UPDATE users SET disabled_at = NULL")
	accepted()
	exec("UPDATE sessions SET expires_at = now() - interval '1 second'")
	rejected("expired session", token)
	exec("UPDATE sessions SET expires_at = now() + interval '1 hour'")
	accepted()
	exec("DELETE FROM users WHERE user_id = 1001")
	rejected("deleted user", token)
}

func TestSessionTouchFailureAndCancellation(t *testing.T) {
	db, service, tracer, sessionID, token := newTracedSession(t)
	ctx := context.Background()
	now := time.Now()
	service.now = func() time.Time { return now }
	key, err := service.CreateAPIKey(ctx, 1001, "touch", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `
CREATE FUNCTION reject_touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'touch rejected'; END $$;
CREATE TRIGGER reject_touch BEFORE UPDATE OF last_used_at ON sessions FOR EACH ROW EXECUTE FUNCTION reject_touch();
CREATE TRIGGER reject_touch BEFORE UPDATE OF last_used_at ON api_keys FOR EACH ROW EXECUTE FUNCTION reject_touch();`); err != nil {
		t.Fatal(err)
	}
	tracer.Take()
	authenticate := func(wantTouches int) {
		t.Helper()
		if _, err := service.AuthenticateBearer(ctx, token); err != nil {
			t.Fatalf("AuthenticateBearer() error = %v", err)
		}
		if _, err := service.AuthenticateAPIKey(ctx, key.Secret); err != nil {
			t.Fatalf("AuthenticateAPIKey() error = %v", err)
		}
		if got := tracer.Take(); got["TouchSession"] != wantTouches || got["TouchAPIKey"] != wantTouches {
			t.Fatalf("statements = %v, want %d of each touch", got, wantTouches)
		}
	}
	touched := func() (used bool) {
		t.Helper()
		if err := db.Pool.QueryRow(ctx, "SELECT last_used_at IS NOT NULL FROM sessions WHERE id = $1", sessionID).Scan(&used); err != nil {
			t.Fatal(err)
		}
		return used
	}
	authenticate(1)
	authenticate(0)
	if _, err := db.Pool.Exec(ctx, "DROP TRIGGER reject_touch ON sessions; DROP TRIGGER reject_touch ON api_keys"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(apiKeyTouchInterval - time.Second)
	authenticate(0)
	if touched() {
		t.Fatal("last_used_at was written although the touch failed")
	}
	now = now.Add(time.Second)
	authenticate(1)
	if !touched() {
		t.Fatal("the touch after the interval was not written")
	}

	if _, err := db.Pool.Exec(ctx, "UPDATE sessions SET last_used_at = NULL"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(apiKeyTouchInterval)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := service.AuthenticateBearer(canceled, token); !errors.Is(err, context.Canceled) {
		t.Fatalf("AuthenticateBearer(canceled) error = %v", err)
	}
	if touched() {
		t.Fatal("a request canceled before validation touched the session")
	}
	service.touchSession(canceled, dbtypes.UUID(sessionID))
	if !touched() {
		t.Fatal("touch was lost after the request was canceled")
	}
	tracer.Take()
	if _, err := service.RenewAccess(ctx, "refresh"); err != nil {
		t.Fatalf("RenewAccess() error = %v", err)
	}
	if got := tracer.Take(); got["TouchSession"] != 0 {
		t.Fatalf("renewal within the interval touched again: %v", got)
	}
}

func TestCreateAPIKeyDoesNotOutliveADisable(t *testing.T) {
	db, service, _, _, _ := newTracedSession(t)
	ctx := context.Background()
	tx, err := db.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	q := sqlcgen.New(tx)
	if _, err := q.SetUserDisabled(ctx, sqlcgen.SetUserDisabledParams{Disabled: true, UserID: 1001}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.RevokeAllAPIKeysForUser(ctx, 1001); err != nil {
		t.Fatal(err)
	}
	created := make(chan error, 1)
	go func() {
		_, err := service.CreateAPIKey(ctx, 1001, "racing", nil)
		created <- err
	}()
	for waiting, deadline := false, time.Now().Add(5*time.Second); !waiting; time.Sleep(10 * time.Millisecond) {
		if err := db.Pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("CreateAPIKey() did not wait for the disable")
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-created; !errors.Is(err, ErrUserNotAllowed) {
		t.Fatalf("CreateAPIKey() during a disable = %v", err)
	}
	if _, err := service.CreateAPIKey(ctx, 1001, "late", nil); !errors.Is(err, ErrUserNotAllowed) {
		t.Fatalf("CreateAPIKey() of a disabled user = %v", err)
	}
	var active int
	if err := db.Pool.QueryRow(ctx, "SELECT count(*) FROM api_keys WHERE user_id = 1001 AND revoked_at IS NULL").Scan(&active); err != nil || active != 0 {
		t.Fatalf("active API keys of a disabled user = %d, %v", active, err)
	}
}

func TestSetUserDisabledIsAtomic(t *testing.T) {
	db, service, _, _, token := newTracedSession(t)
	ctx := context.Background()
	key, err := service.CreateAPIKey(ctx, 1001, "atomic", nil)
	if err != nil {
		t.Fatal(err)
	}
	credentials := map[string]func() error{
		"bearer":          func() error { _, err := service.AuthenticateBearer(ctx, token); return err },
		"API key":         func() error { _, err := service.AuthenticateAPIKey(ctx, key.Secret); return err },
		"ordered bearer":  func() error { _, err := service.AuthenticateOrderedBearer(ctx, token); return err },
		"ordered API key": func() error { _, err := service.AuthenticateOrderedAPIKey(ctx, key.Secret); return err },
	}
	state := func() (disabled bool, active int) {
		t.Helper()
		if err := db.Pool.QueryRow(ctx, `
SELECT disabled_at IS NOT NULL,
       (SELECT count(*) FROM sessions WHERE user_id = 1001 AND revoked_at IS NULL)
     + (SELECT count(*) FROM api_keys WHERE user_id = 1001 AND revoked_at IS NULL)
FROM users WHERE user_id = 1001`).Scan(&disabled, &active); err != nil {
			t.Fatal(err)
		}
		return disabled, active
	}
	if _, err := db.Pool.Exec(ctx, `
CREATE FUNCTION reject_revoke() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'revoke rejected'; END $$;
CREATE TRIGGER reject_revoke BEFORE UPDATE OF revoked_at ON api_keys FOR EACH ROW EXECUTE FUNCTION reject_revoke();`); err != nil {
		t.Fatal(err)
	}
	if row, err := service.SetUserDisabled(ctx, 1001, true); err == nil || row != nil {
		t.Fatalf("SetUserDisabled() = %#v, %v, want the revoke error", row, err)
	}
	if disabled, active := state(); disabled || active != 2 {
		t.Fatalf("after a failed disable: disabled = %v, active credentials = %d, want false and 2", disabled, active)
	}
	for name, authenticate := range credentials {
		if err := authenticate(); err != nil {
			t.Fatalf("%s after a failed disable: %v", name, err)
		}
	}

	if _, err := db.Pool.Exec(ctx, "DROP TRIGGER reject_revoke ON api_keys"); err != nil {
		t.Fatal(err)
	}
	row, err := service.SetUserDisabled(ctx, 1001, true)
	if err != nil || !row.DisabledAt.Valid {
		t.Fatalf("SetUserDisabled() = %#v, %v", row, err)
	}
	if disabled, active := state(); !disabled || active != 0 {
		t.Fatalf("after a disable: disabled = %v, active credentials = %d, want true and 0", disabled, active)
	}
	for name, authenticate := range credentials {
		if err := authenticate(); !errors.Is(err, ErrInvalidCredential) {
			t.Fatalf("%s after a disable: error = %v", name, err)
		}
	}

	row, err = service.SetUserDisabled(ctx, 1001, false)
	if err != nil || row.DisabledAt.Valid {
		t.Fatalf("SetUserDisabled(false) = %#v, %v", row, err)
	}
	if disabled, active := state(); disabled || active != 0 {
		t.Fatalf("after an enable: disabled = %v, active credentials = %d, want false and 0", disabled, active)
	}
}
