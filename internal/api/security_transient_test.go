package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ogen-go/ogen/ogenerrors"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
)

type failingAuthenticator struct{ err error }

func (f failingAuthenticator) AuthenticateBearer(context.Context, string) (Identity, error) {
	return Identity{}, f.err
}

func (f failingAuthenticator) AuthenticateAPIKey(context.Context, string) (Identity, error) {
	return Identity{}, f.err
}

func (f failingAuthenticator) AuthenticateOrderedBearer(context.Context, string) (principal.OrderedProof, error) {
	return principal.OrderedProof{}, f.err
}

func (f failingAuthenticator) AuthenticateOrderedAPIKey(context.Context, string) (principal.OrderedProof, error) {
	return principal.OrderedProof{}, f.err
}

func (f failingAuthenticator) AuthenticateTicket(context.Context, string) (int64, error) {
	return 0, f.err
}

func (f failingAuthenticator) AuthenticateOrderedTicketSnapshot(context.Context, string) (events.TicketIdentity, error) {
	return events.TicketIdentity{}, f.err
}

func TestSecurityTransientAuthErrorIsNotUnauthorized(t *testing.T) {
	t.Parallel()
	ordered := context.WithValue(context.Background(), streamQueryFactsKey{}, streamQueryFacts{modePresent: true, modeValid: true})
	handlers := []struct {
		name string
		ctx  context.Context
		call func(*Security, context.Context) error
	}{
		{"bearer", context.Background(), func(s *Security, ctx context.Context) error {
			_, err := s.HandleBearerAuth(ctx, gen.ListFilesOperation, gen.BearerAuth{Token: "t"})
			return err
		}},
		{"bearer_ordered", ordered, func(s *Security, ctx context.Context) error {
			_, err := s.HandleBearerAuth(ctx, gen.StreamEventsOperation, gen.BearerAuth{Token: "t"})
			return err
		}},
		{"api_key", context.Background(), func(s *Security, ctx context.Context) error {
			_, err := s.HandleExternalApiKeyAuth(ctx, gen.ListFilesOperation, gen.ExternalApiKeyAuth{APIKey: "k"})
			return err
		}},
		{"api_key_ordered", ordered, func(s *Security, ctx context.Context) error {
			_, err := s.HandleExternalApiKeyAuth(ctx, gen.StreamEventsOperation, gen.ExternalApiKeyAuth{APIKey: "k"})
			return err
		}},
		{"cookie", context.Background(), func(s *Security, ctx context.Context) error {
			_, err := s.HandleCookieAuth(ctx, gen.ListFilesOperation, gen.CookieAuth{APIKey: "c"})
			return err
		}},
		{"event_ticket", context.Background(), func(s *Security, ctx context.Context) error {
			_, err := s.HandleEventTicketAuth(ctx, gen.StreamEventsOperation, gen.EventTicketAuth{APIKey: "e"})
			return err
		}},
		{"event_ticket_ordered", ordered, func(s *Security, ctx context.Context) error {
			_, err := s.HandleEventTicketAuth(ctx, gen.StreamEventsOperation, gen.EventTicketAuth{APIKey: "e"})
			return err
		}},
	}
	cases := []struct {
		name       string
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{"db_down", errors.New("db down"), http.StatusServiceUnavailable, "auth_unavailable", "1"},
		{"invalid_credential", authn.ErrInvalidCredential, http.StatusUnauthorized, "unauthorized", ""},
		{"user_not_allowed", authn.ErrUserNotAllowed, http.StatusUnauthorized, "unauthorized", ""},
		{"session_not_found", authn.ErrSessionNotFound, http.StatusUnauthorized, "unauthorized", ""},
		{"invalid_ticket", events.ErrInvalidTicket, http.StatusUnauthorized, "unauthorized", ""},
		{"canceled", context.Canceled, 0, "", ""},
	}
	for _, h := range handlers {
		for _, tc := range cases {
			t.Run(h.name+"/"+tc.name, func(t *testing.T) {
				fake := failingAuthenticator{err: tc.err}
				security := NewSecurity(fake, fake)
				err := h.call(security, h.ctx)
				if err == nil {
					t.Fatal("handler accepted a failing credential")
				}
				rec := httptest.NewRecorder()
				ErrorHandler(context.Background(), rec, httptest.NewRequest(http.MethodGet, "/", nil), &ogenerrors.SecurityError{Security: "BearerAuth", Err: err})
				if tc.status == 0 {
					if rec.Body.Len() != 0 || rec.Code == http.StatusUnauthorized {
						t.Fatalf("cancellation produced status %d body %q", rec.Code, rec.Body.String())
					}
					return
				}
				var body struct {
					Error struct {
						Code string `json:"code"`
					} `json:"error"`
				}
				if decodeErr := json.Unmarshal(rec.Body.Bytes(), &body); decodeErr != nil {
					t.Fatalf("decode body: %v", decodeErr)
				}
				if rec.Code != tc.status || body.Error.Code != tc.code || rec.Header().Get("Retry-After") != tc.retryAfter {
					t.Fatalf("status=%d code=%q retry-after=%q, want %d %q %q", rec.Code, body.Error.Code, rec.Header().Get("Retry-After"), tc.status, tc.code, tc.retryAfter)
				}
			})
		}
	}
}

func assertAuthResponse(t *testing.T, err error, status int, code, retryAfter string) {
	t.Helper()
	assertErrorResponse(t, context.Background(), &ogenerrors.SecurityError{Security: "BearerAuth", Err: err}, status, code, retryAfter)
}

func assertErrorResponse(t *testing.T, ctx context.Context, err error, status int, code, retryAfter string) {
	t.Helper()
	rec := httptest.NewRecorder()
	ErrorHandler(ctx, rec, httptest.NewRequest(http.MethodGet, "/", nil), err)
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if decodeErr := json.Unmarshal(rec.Body.Bytes(), &body); decodeErr != nil {
		t.Fatalf("decode body: %v", decodeErr)
	}
	if rec.Code != status || body.Error.Code != code || rec.Header().Get("Retry-After") != retryAfter {
		t.Fatalf("err=%v status=%d code=%q retry-after=%q, want %d %q %q", err, rec.Code, body.Error.Code, rec.Header().Get("Retry-After"), status, code, retryAfter)
	}
}

type unusedLogin struct{ authn.TelegramLogin }

// TestSecurityRealAuthnBearerClassification drives the real authn service; the
// pool points at a closed port, so any credential that reaches the store is an outage.
func TestSecurityRealAuthnBearerClassification(t *testing.T) {
	t.Parallel()
	pool, err := pgxpool.New(context.Background(), "postgres://u:p@127.0.0.1:1/x?connect_timeout=1&sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	cipher, err := secureblob.New("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if err != nil {
		t.Fatal(err)
	}
	const key = "0123456789abcdef0123456789abcdef"
	service, err := authn.NewService(pool, cipher, unusedLogin{}, authn.Config{
		SigningKey: key, Issuer: "test", AccessTokenTTL: time.Hour, RefreshTokenTTL: time.Hour, LoginFlowTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	sign := func(signingKey string, exp time.Time) string {
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"iss": "test", "sub": "1001", "sid": uuid.NewString(), "exp": exp.Unix(),
		}).SignedString([]byte(signingKey))
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	ordered := context.WithValue(context.Background(), streamQueryFactsKey{}, streamQueryFacts{modePresent: true, modeValid: true})
	cases := []struct {
		name   string
		token  string
		status int
		code   string
		retry  string
	}{
		{"unknown_bearer", "missing-token", http.StatusUnauthorized, "unauthorized", ""},
		{"malformed_jwt", "a.b.c", http.StatusUnauthorized, "unauthorized", ""},
		{"expired_jwt", sign(key, time.Now().Add(-time.Hour)), http.StatusUnauthorized, "unauthorized", ""},
		{"bad_signature", sign("ffffffffffffffffffffffffffffffff", time.Now().Add(time.Hour)), http.StatusUnauthorized, "unauthorized", ""},
		{"store_outage", sign(key, time.Now().Add(time.Hour)), http.StatusServiceUnavailable, "auth_unavailable", "1"},
	}
	security := NewSecurity(service)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := security.HandleBearerAuth(context.Background(), gen.ListFilesOperation, gen.BearerAuth{Token: tc.token})
			assertAuthResponse(t, err, tc.status, tc.code, tc.retry)
			_, err = security.HandleBearerAuth(ordered, gen.StreamEventsOperation, gen.BearerAuth{Token: tc.token})
			assertAuthResponse(t, err, tc.status, tc.code, tc.retry)
		})
	}
	_, err = security.HandleExternalApiKeyAuth(context.Background(), gen.ListFilesOperation, gen.ExternalApiKeyAuth{APIKey: "tdk_unknown"})
	assertAuthResponse(t, err, http.StatusServiceUnavailable, "auth_unavailable", "1")
}

func TestOrderedAuthInternalTimeoutIs503(t *testing.T) {
	t.Parallel()
	live := context.WithValue(context.Background(), streamQueryFactsKey{}, streamQueryFacts{modePresent: true, modeValid: true})
	expired, cancel := context.WithDeadline(live, time.Unix(0, 0))
	defer cancel()
	fake := failingAuthenticator{err: context.DeadlineExceeded}
	security := NewSecurity(fake, fake)
	for name, call := range map[string]func(context.Context) error{
		"bearer": func(ctx context.Context) error {
			_, err := security.HandleBearerAuth(ctx, gen.StreamEventsOperation, gen.BearerAuth{Token: "t"})
			return err
		},
		"api_key": func(ctx context.Context) error {
			_, err := security.HandleExternalApiKeyAuth(ctx, gen.StreamEventsOperation, gen.ExternalApiKeyAuth{APIKey: "k"})
			return err
		},
		"event_ticket": func(ctx context.Context) error {
			_, err := security.HandleEventTicketAuth(ctx, gen.StreamEventsOperation, gen.EventTicketAuth{APIKey: "e"})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			assertErrorResponse(t, live, &ogenerrors.SecurityError{Err: call(live)}, http.StatusServiceUnavailable, "auth_unavailable", "1")
			assertErrorResponse(t, expired, &ogenerrors.SecurityError{Err: call(expired)}, http.StatusGatewayTimeout, "request_timeout", "1")
		})
	}
	t.Run("real_service", func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		security, token := cutAuthn(t, func(*net.TCPConn) { <-release })
		_, err := security.HandleBearerAuth(live, gen.StreamEventsOperation, gen.BearerAuth{Token: token})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want the internal validation timeout", err)
		}
		assertAuthResponse(t, err, http.StatusServiceUnavailable, "auth_unavailable", "1")
	})
}

// cutAuthn returns the real authn service on a cutPostgres server, and a valid bearer token for it.
func cutAuthn(t *testing.T, end func(*net.TCPConn)) (*Security, string) {
	t.Helper()
	const key = "0123456789abcdef0123456789abcdef"
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": "test", "sub": "1001", "sid": uuid.NewString(), "exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	cipher, err := secureblob.New("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(context.Background(), cutPostgres(t, end))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	service, err := authn.NewService(pool, cipher, unusedLogin{}, authn.Config{
		SigningKey: key, Issuer: "test", AccessTokenTTL: time.Hour, RefreshTokenTTL: time.Hour, LoginFlowTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewSecurity(service), token
}

// TestSecurityLostConnectionIsNotUnauthorized cuts the connection during the real credential
// queries: pgx then returns errors without a database type, which must stay transient.
func TestSecurityLostConnectionIsNotUnauthorized(t *testing.T) {
	t.Parallel()
	var opErr *net.OpError
	for _, tc := range []struct {
		name  string
		end   func(*net.TCPConn)
		match func(error) bool
	}{
		{"unexpected_eof", func(conn *net.TCPConn) { _ = conn.Close() }, func(err error) bool { return errors.Is(err, io.ErrUnexpectedEOF) }},
		{"net_op_error", func(conn *net.TCPConn) { _ = conn.SetLinger(0); _ = conn.Close() }, func(err error) bool { return errors.As(err, &opErr) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			security, token := cutAuthn(t, tc.end)
			_, bearerErr := security.HandleBearerAuth(context.Background(), gen.ListFilesOperation, gen.BearerAuth{Token: token})
			_, apiKeyErr := security.HandleExternalApiKeyAuth(context.Background(), gen.ListFilesOperation, gen.ExternalApiKeyAuth{APIKey: "tdk_unknown"})
			for _, err := range []error{bearerErr, apiKeyErr} {
				if !tc.match(err) {
					t.Fatalf("error = %v, want %s", err, tc.name)
				}
				assertAuthResponse(t, err, http.StatusServiceUnavailable, "auth_unavailable", "1")
			}
		})
	}
}
