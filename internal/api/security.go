package api

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/authn"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/principal"
)

var (
	ErrUnauthenticated = errors.New("authentication failed")
	ErrInvalidIdentity = error(logging.Reason("authenticated identity is invalid"))
	ErrAuthUnavailable = error(logging.Reason("authentication unavailable"))
)

// classifyAuthError keeps 401 for rejected credentials only; store or network
// failures while checking a credential are transient and must not log clients out.
// A deadline counts as the request's own only when ctx has ended.
func classifyAuthError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, authn.ErrInvalidCredential), errors.Is(err, authn.ErrUserNotAllowed),
		errors.Is(err, authn.ErrSessionNotFound), errors.Is(err, authn.ErrAPIKeyNotFound),
		errors.Is(err, events.ErrInvalidTicket), errors.Is(err, events.ErrUnknownOwner):
		return errors.Join(ErrUnauthenticated, err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil:
		return err
	default:
		return errors.Join(ErrAuthUnavailable, err)
	}
}

type Identity = principal.Identity

type Authenticator interface {
	AuthenticateBearer(context.Context, string) (Identity, error)
	AuthenticateAPIKey(context.Context, string) (Identity, error)
}

type EventTicketAuthenticator interface {
	AuthenticateTicket(context.Context, string) (int64, error)
}

// OrderedCredentialValidator validates a bearer or API key together with the
// owner incarnation on one read-only snapshot.
type OrderedCredentialValidator interface {
	AuthenticateOrderedBearer(context.Context, string) (principal.OrderedProof, error)
	AuthenticateOrderedAPIKey(context.Context, string) (principal.OrderedProof, error)
}

// OrderedEventTicketAuthenticator validates an event ticket together with its
// owner incarnation on one read-only snapshot.
type OrderedEventTicketAuthenticator interface {
	AuthenticateOrderedTicketSnapshot(context.Context, string) (events.TicketIdentity, error)
}

// userChecker is implemented by authn.Service.
type userChecker interface {
	CheckUserEnabled(context.Context, int64) error
}

type Security struct {
	authenticator     Authenticator
	eventTickets      EventTicketAuthenticator
	publicFileContent bool
}

func NewSecurity(authenticator Authenticator, eventTickets ...EventTicketAuthenticator) *Security {
	security := &Security{authenticator: authenticator}
	if len(eventTickets) > 0 {
		security.eventTickets = eventTickets[0]
	}
	return security
}

// WithPublicFileContent enables anonymous streaming for the file content endpoints only.
func (s *Security) WithPublicFileContent(enabled bool) *Security {
	s.publicFileContent = enabled
	return s
}

func isFileContentOperation(operation gen.OperationName) bool {
	switch operation {
	case gen.DownloadFileOperation, gen.DownloadFileLegacyOperation, gen.HeadFileOperation, gen.HeadFileLegacyOperation:
		return true
	default:
		return false
	}
}

// A private request context marker prevents clients from forging the internal bypass credential.
type publicFileContentContextKey struct{}

const publicFileContentToken = "teldrive-internal-public-file-content"

func isPublicFileContent(ctx context.Context) bool {
	allowed, _ := ctx.Value(publicFileContentContextKey{}).(bool)
	return allowed
}

func IdentityFromContext(ctx context.Context) (Identity, bool) {
	return principal.FromContext(ctx)
}

func UserIDFromContext(ctx context.Context) (int64, error) {
	identity, ok := IdentityFromContext(ctx)
	if !ok {
		return 0, ErrUnauthenticated
	}
	return identity.UserID, nil
}

func HasRole(ctx context.Context, role string) bool {
	identity, ok := IdentityFromContext(ctx)
	if !ok {
		return false
	}
	return slices.Contains(identity.Roles, role)
}

func HasAdminRole(ctx context.Context) bool {
	return HasRole(ctx, "admin") || HasRole(ctx, "owner")
}

func (s *Security) HandleBearerAuth(ctx context.Context, operation gen.OperationName, auth gen.BearerAuth) (context.Context, error) {
	if operation == gen.StreamEventsOperation && isOrderedStreamRequest(ctx) {
		if s == nil {
			return ctx, ErrUnauthenticated
		}
		validator, ok := s.authenticator.(OrderedCredentialValidator)
		if !ok || strings.TrimSpace(auth.Token) == "" {
			return ctx, ErrUnauthenticated
		}
		proof, err := validator.AuthenticateOrderedBearer(ctx, auth.Token)
		if err != nil {
			return ctx, classifyAuthError(ctx, err)
		}
		return withOrderedProof(ctx, proof)
	}
	if s != nil && s.publicFileContent && isFileContentOperation(operation) && isPublicFileContent(ctx) && auth.Token == publicFileContentToken {
		return ctx, nil
	}
	if s == nil || s.authenticator == nil || strings.TrimSpace(auth.Token) == "" {
		return ctx, ErrUnauthenticated
	}
	identity, err := s.authenticator.AuthenticateBearer(ctx, auth.Token)
	if err != nil {
		return ctx, classifyAuthError(ctx, err)
	}
	if identity.UserID <= 0 {
		return ctx, ErrInvalidIdentity
	}
	auth.Roles = append([]string(nil), identity.Roles...)
	return withStreamRecheck(principal.WithIdentity(ctx, identity), operation, func(ctx context.Context) error {
		_, err := s.HandleBearerAuth(ctx, operation, auth)
		return err
	}), nil
}

func (s *Security) HandleExternalApiKeyAuth(ctx context.Context, operation gen.OperationName, auth gen.ExternalApiKeyAuth) (context.Context, error) {
	if operation == gen.StreamEventsOperation && isOrderedStreamRequest(ctx) {
		if s == nil {
			return ctx, ErrUnauthenticated
		}
		validator, ok := s.authenticator.(OrderedCredentialValidator)
		if !ok || strings.TrimSpace(auth.APIKey) == "" {
			return ctx, ErrUnauthenticated
		}
		proof, err := validator.AuthenticateOrderedAPIKey(ctx, auth.APIKey)
		if err != nil {
			return ctx, classifyAuthError(ctx, err)
		}
		return withOrderedProof(ctx, proof)
	}
	if s == nil || s.authenticator == nil || strings.TrimSpace(auth.APIKey) == "" {
		return ctx, ErrUnauthenticated
	}
	identity, err := s.authenticator.AuthenticateAPIKey(ctx, auth.APIKey)
	if err != nil {
		return ctx, classifyAuthError(ctx, err)
	}
	if identity.UserID <= 0 {
		return ctx, ErrInvalidIdentity
	}
	auth.Roles = append([]string(nil), identity.Roles...)
	return withStreamRecheck(principal.WithIdentity(ctx, identity), operation, func(ctx context.Context) error {
		_, err := s.HandleExternalApiKeyAuth(ctx, operation, auth)
		return err
	}), nil
}

func (s *Security) HandleCookieAuth(ctx context.Context, _ gen.OperationName, auth gen.CookieAuth) (context.Context, error) {
	if s == nil || s.authenticator == nil || strings.TrimSpace(auth.APIKey) == "" {
		return ctx, ErrUnauthenticated
	}
	identity, err := s.authenticator.AuthenticateBearer(ctx, auth.APIKey)
	if err != nil {
		return ctx, classifyAuthError(ctx, err)
	}
	if identity.UserID <= 0 {
		return ctx, ErrInvalidIdentity
	}
	auth.Roles = append([]string(nil), identity.Roles...)
	return principal.WithIdentity(ctx, identity), nil
}

func (s *Security) HandleEventTicketAuth(ctx context.Context, operation gen.OperationName, auth gen.EventTicketAuth) (context.Context, error) {
	if operation == gen.StreamEventsOperation && isOrderedStreamRequest(ctx) {
		if s == nil {
			return ctx, ErrUnauthenticated
		}
		validator, ok := s.eventTickets.(OrderedEventTicketAuthenticator)
		if !ok || strings.TrimSpace(auth.APIKey) == "" {
			return ctx, ErrUnauthenticated
		}
		identity, err := validator.AuthenticateOrderedTicketSnapshot(ctx, auth.APIKey)
		if err != nil {
			return ctx, classifyAuthError(ctx, err)
		}
		return withOrderedProof(ctx, principal.OrderedProof{
			UserID: identity.UserID, OwnerIncarnation: identity.OwnerIncarnation,
			CredentialKind: "event_ticket", CredentialID: identity.Digest,
			ValidatedAt: time.Now().UTC(), ExpiresAt: identity.ExpiresAt,
		})
	}
	if s == nil || s.eventTickets == nil || strings.TrimSpace(auth.APIKey) == "" {
		return ctx, ErrUnauthenticated
	}
	userID, err := s.eventTickets.AuthenticateTicket(ctx, auth.APIKey)
	if err != nil {
		return ctx, classifyAuthError(ctx, err)
	}
	if userID <= 0 {
		return ctx, ErrInvalidIdentity
	}
	ctx = principal.WithIdentity(ctx, principal.Identity{UserID: userID, Source: "event_ticket"})
	// A ticket opens the stream and may end before it: EventSource cannot come back with
	// an expired one. It does not name the session that asked for it.
	return withStreamRecheck(ctx, operation, func(ctx context.Context) error {
		users, ok := s.authenticator.(userChecker)
		if !ok {
			return ErrUnauthenticated
		}
		if err := users.CheckUserEnabled(ctx, userID); err != nil {
			return classifyAuthError(ctx, err)
		}
		return nil
	}), nil
}

type streamRecheckKey struct{}

// withStreamRecheck lets an event stream repeat the check of the credential that opened it.
func withStreamRecheck(ctx context.Context, operation gen.OperationName, recheck func(context.Context) error) context.Context {
	if operation != gen.StreamEventsOperation {
		return ctx
	}
	return context.WithValue(ctx, streamRecheckKey{}, recheck)
}

// streamCredentialRejected is false when the check itself fails: only a refusal ends a stream.
func streamCredentialRejected(ctx context.Context) bool {
	recheck, ok := ctx.Value(streamRecheckKey{}).(func(context.Context) error)
	if !ok {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, orderedDBTimeout)
	defer cancel()
	err := recheck(ctx)
	return errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrInvalidIdentity)
}

func withOrderedProof(ctx context.Context, proof principal.OrderedProof) (context.Context, error) {
	if proof.UserID <= 0 || proof.OwnerIncarnation == uuid.Nil || proof.ValidatedAt.IsZero() {
		return ctx, ErrInvalidIdentity
	}
	identity := principal.Identity{UserID: proof.UserID, Source: proof.CredentialKind}
	if proof.CredentialKind == "bearer" {
		sessionID, err := uuid.Parse(proof.CredentialID)
		if err != nil {
			return ctx, ErrInvalidIdentity
		}
		identity.SessionID = sessionID
	}
	return principal.WithOrderedProof(principal.WithIdentity(ctx, identity), proof), nil
}

var _ gen.SecurityHandler = (*Security)(nil)
