package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

var ErrClientUnavailable = error(logging.Reason("Telegram client is unavailable"))

// ErrAccountRevoked marks a failure caused by a Telegram account whose
// credentials were permanently rejected. The account has already been taken out
// of selection, so the same work may be retried on a newly chosen account.
var ErrAccountRevoked = error(logging.Reason("Telegram account credentials revoked"))

// ErrAccountUnreachable marks a failure caused by an account that could not
// connect to Telegram, so it says nothing about the account itself.
var ErrAccountUnreachable = error(logging.Reason("could not connect to Telegram"))

// MayTryAnotherAccount reports whether work that has not begun may go on to a
// further account, after tried ones failed since started. A second one that got
// no answer in time shows that Telegram or the network is at fault.
func MayTryAnotherAccount(tried int, started time.Time) bool {
	return tried < 2 || tried < maxSearchAccounts && time.Since(started) < searchTimeout
}

// LoginLostError reports that Telegram no longer accepts the login of a user
// account, or that no session of the user is valid any more. Only the user can
// repair that, with a new login.
type LoginLostError struct {
	UserID int64
	Err    error // the answer of Telegram or ErrSignedOut, if any
}

func (e *LoginLostError) Error() string {
	const text = "the Telegram sign-in has expired; sign in again"
	if e.Err == nil {
		return text
	}
	return text + ": " + e.Err.Error()
}

func (e *LoginLostError) Unwrap() error { return e.Err }

func (e *LoginLostError) Is(target error) bool { return target == ErrSignedOut }

// otherDCError is the loss of the login key for another DC than that of the account.
// The client makes such keys itself, from the login of the account.
type otherDCError struct{ err error }

func (e *otherDCError) Error() string { return e.err.Error() }
func (e *otherDCError) Unwrap() error { return e.err }

func lostAtOtherDC(err error) error {
	if telegram.IsAuthLost(err) {
		return &otherDCError{err: err}
	}
	return err
}

// IsLoginLost reports that Telegram no longer accepts the login key of the account.
func IsLoginLost(err error) bool {
	_, other := errors.AsType[*otherDCError](err)
	return telegram.IsAuthLost(err) && !other
}

type clientIDContextKey struct{}

func WithClientID(ctx context.Context, clientID int64) context.Context {
	if clientID <= 0 {
		return ctx
	}
	return context.WithValue(ctx, clientIDContextKey{}, clientID)
}

func ClientID(ctx context.Context) (int64, bool) {
	clientID, ok := ctx.Value(clientIDContextKey{}).(int64)
	return clientID, ok && clientID > 0
}

// ClientProvider owns user/bot session lookup, persistent session storage, and
// gotd middleware construction. Returning a new or safely reusable client is an
// infrastructure concern; storage business logic only needs the running API.
type ClientProvider interface {
	Client(ctx context.Context, userID int64, operation Operation) (*telegram.Client, error)
}

type ClientProviderFunc func(context.Context, int64, Operation) (*telegram.Client, error)

func (f ClientProviderFunc) Client(ctx context.Context, userID int64, operation Operation) (*telegram.Client, error) {
	return f(ctx, userID, operation)
}

// ClientRunner is the production Runner for gotd. It guarantees that every raw
// tg.Client callback executes inside telegram.Client.Run, so authentication,
// updates, reconnects, flood waits, and connection cleanup share one lifetime.
type ClientRunner struct {
	Provider ClientProvider
	Factory  *Factory
}

// RunClientOperation requires the callback to finish successfully before treating
// a client run as successful. gotd's Client.Run can return nil on cancellation,
// even when the callback failed or never ran. Its normal shutdown also cancels
// the callback context, so that context alone cannot establish failure.
func RunClientOperation(ctx context.Context, run func(context.Context, func(context.Context) error) error, fn func(context.Context) error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	var callbackErr error
	completed := false
	err := run(ctx, func(runCtx context.Context) error {
		callbackErr = fn(runCtx)
		completed = callbackErr == nil
		return callbackErr
	})
	if err != nil {
		return err
	}
	if completed {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil {
		return errors.Join(cause, callbackErr)
	}
	if callbackErr != nil {
		return callbackErr
	}
	return ErrClientUnavailable
}

type PooledRunner interface {
	RunPooled(ctx context.Context, userID int64, operation Operation, connections int, fn func(context.Context, *tg.Client) error) error
}

func (r ClientRunner) Run(ctx context.Context, userID int64, operation Operation, fn func(context.Context, *tg.Client) error) error {
	return r.run(ctx, userID, operation, 1, fn)
}

func (r ClientRunner) RunPooled(ctx context.Context, userID int64, operation Operation, connections int, fn func(context.Context, *tg.Client) error) error {
	return r.run(ctx, userID, operation, connections, fn)
}

func (r ClientRunner) run(ctx context.Context, userID int64, operation Operation, connections int, fn func(context.Context, *tg.Client) error) error {
	if r.Provider == nil || userID <= 0 || connections < 1 || fn == nil {
		return ErrInvalidRequest
	}
	client, err := r.Provider.Client(ctx, userID, operation)
	if err != nil {
		return fmt.Errorf("get Telegram client for %s: %w", operation, err)
	}
	if client == nil {
		return ErrClientUnavailable
	}
	clientCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	err = RunClientOperation(clientCtx, client.Run, func(runCtx context.Context) error {
		status, err := client.Auth().Status(runCtx)
		if err != nil {
			return fmt.Errorf("get Telegram authorization status: %w", err)
		}
		if !status.Authorized || status.User == nil {
			return &LoginLostError{UserID: userID}
		}
		if operation == OperationManage && status.User.Bot {
			return fmt.Errorf("Telegram manage operation requires a user session, got bot account %d", status.User.ID)
		}
		slog.DebugContext(runCtx, "Telegram client authenticated",
			"user_id", userID,
			"operation", operation,
			"telegram_id", status.User.ID,
			"telegram_username", status.User.Username,
			"is_bot", status.User.Bot,
		)

		api := client.API()
		if connections > 1 {
			if r.Factory == nil {
				return ErrTelegramConfiguration
			}
			pooled, closePool, err := r.Factory.PooledAPI(client, status.User.ID, connections)
			if err != nil {
				return err
			}
			defer closePool()
			api = pooled
		}
		// A warm client would go on with the lost key, also with that of another DC, and fail every request.
		return fn(WithClientID(runCtx, status.User.ID), tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			err := api.Invoker().Invoke(ctx, input, output)
			if IsLoginLost(err) {
				err = &LoginLostError{UserID: userID, Err: err}
				cancel(err)
			} else if telegram.IsAuthLost(err) && r.Factory.mayEndForOtherDC(status.User.ID) {
				cancel(err)
			}
			return err
		})))
	})
	if cause := context.Cause(clientCtx); err != nil && telegram.IsAuthLost(cause) {
		err = cause
	}
	if err != nil {
		if IsLoginLost(err) && !errors.Is(err, ErrSignedOut) {
			err = &LoginLostError{UserID: userID, Err: err}
		}
		return fmt.Errorf("run Telegram client for %s: %w", operation, err)
	}
	return nil
}

func runWithConnections(ctx context.Context, runner Runner, userID int64, operation Operation, connections int, fn func(context.Context, *tg.Client) error) error {
	if pooled, ok := runner.(PooledRunner); ok && connections > 1 {
		return pooled.RunPooled(ctx, userID, operation, connections, fn)
	}
	return runner.Run(ctx, userID, operation, fn)
}

var _ Runner = ClientRunner{}
var _ PooledRunner = ClientRunner{}
