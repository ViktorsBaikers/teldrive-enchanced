package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ogen-go/ogen/ogenerrors"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/principal"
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
