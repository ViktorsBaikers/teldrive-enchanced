package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

var transientTelegramErrors = []string{
	"RPC_CALL_FAIL",
	"RPC_MCGET_FAIL",
	"WORKER_BUSY_TOO_LONG_RETRY",
	"STORAGE_CHOOSE_VOLUME_FAILED",
}

// isRetryableRPC reports whether input is safe to send again after a transient
// failure. channels.createChannel carries no random_id or other idempotency
// token, so a retry can create a second channel with the same title.
func isRetryableRPC(input bin.Encoder) bool {
	switch input.(type) {
	case *tg.ChannelsCreateChannelRequest:
		return false
	default:
		return true
	}
}

// saveAnswerLimit is how long one saved file part may wait for its answer. gotd
// waits without end while the server answers pings. A pong passes the part on the
// same connection, and without any gotd closes it after 109 s at the latest, so a
// slow link does not reach the limit.
const saveAnswerLimit = 2 * time.Minute

func isFilePartSave(input bin.Encoder) bool {
	switch input.(type) {
	case *tg.UploadSaveFilePartRequest, *tg.UploadSaveBigFilePartRequest:
		return true
	}
	return false
}

// isLostFileTransfer reports that the connection ended after Telegram had
// acknowledged a request which may be applied twice: it reads bytes, or stores a
// file part under its own number.
func isLostFileTransfer(input bin.Encoder, err error) bool {
	_, read := input.(*tg.UploadGetFileRequest)
	return (read || isFilePartSave(input)) && errors.Is(err, rpc.ErrResultLost)
}

// lookupAnswerLimit is how long a sent lookup may wait for its answer, and
// lookupConnectLimit how long it may wait for a connection. A flood wait before it does
// not count: on the only account of a stream it may be longer.
const (
	lookupAnswerLimit  = 20 * time.Second
	lookupConnectLimit = time.Minute
)

func isLookup(input bin.Encoder) bool {
	switch input.(type) {
	case *tg.ChannelsGetMessagesRequest, *tg.ChannelsGetChannelsRequest:
		return true
	}
	return false
}

var (
	errSaveUnanswered   = fmt.Errorf("no answer of Telegram within %s: %w", saveAnswerLimit, context.DeadlineExceeded)
	errLookupUnanswered = fmt.Errorf("no answer of Telegram to a lookup: %w", context.DeadlineExceeded)
)

type answerTimerKey struct{}

// answerLimit is zero for a request that may wait without end.
func answerLimit(input bin.Encoder) (time.Duration, error) {
	switch {
	case isFilePartSave(input):
		return saveAnswerLimit, errSaveUnanswered
	case isLookup(input):
		return lookupAnswerLimit, errLookupUnanswered
	}
	return 0, nil
}

// awaitConnection stops the timer of a file part save, for which a queue says nothing
// about Telegram. Somebody waits for a lookup, so it gets lookupConnectLimit.
func awaitConnection(timer *time.Timer, input bin.Encoder) {
	if isLookup(input) {
		timer.Reset(lookupConnectLimit)
	} else {
		timer.Stop()
	}
}

// limitAnswers ends a file part save or a lookup that waits too long for its answer: gotd
// waits without end while the server answers pings. It must stay inside the gate and the
// rate limiter, and cancelSafePool sets the timer anew while a call waits for a connection.
var limitAnswers = telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		limit, unanswered := answerLimit(input)
		if limit == 0 {
			return next.Invoke(ctx, input, output)
		}
		limited, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		timer := time.AfterFunc(limit, func() { cancel(unanswered) })
		defer timer.Stop()
		err := next.Invoke(context.WithValue(limited, answerTimerKey{}, timer), input, output)
		if err != nil && context.Cause(limited) == unanswered {
			return unanswered
		}
		return err
	}
})

var transientTelegramMessages = []string{
	"timeout",
	"timedout",
	"no workers running",
	"memory limit exit",
	"connection dead",
	"engine was closed",
	"broken pipe",
	"connection reset by peer",
}

// awaitedRetryDelay is how late a reader may see that Telegram has its next chunk again: a
// player stands still meanwhile. aheadRetryDelay is that of the chunks behind it, as each request
// counts in the rate of the bot, which other streams need.
const (
	awaitedRetryDelay = time.Second
	aheadRetryDelay   = 10 * time.Second
)

// retryMiddleware repeats a request max times with a growing delay. A chunk of a stream has the
// delays above from its second repeat on, but for no longer in all. The first comes early for
// each chunk: most refusals are single ones, and the reader is there soon.
type retryMiddleware struct{ max int }

// The durable lifecycle policy, not either retry loop, owns destructive replay.
type receiptRetryBypass struct{ retry telegram.Middleware }

func (m receiptRetryBypass) Handle(next tg.Invoker) telegram.InvokeFunc {
	retrying := m.retry.Handle(next)
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		if isLifecycleRPC(input) {
			if err := ctx.Err(); err != nil {
				return err
			}
			return next.Invoke(ctx, input, output)
		}
		return retrying(ctx, input, output)
	}
}

func isLifecycleRPC(input bin.Encoder) bool {
	switch input.(type) {
	case *tg.ChannelsDeleteMessagesRequest, *tg.ChannelsDeleteChannelRequest:
		return true
	}
	return false
}

func (m retryMiddleware) Handle(next tg.Invoker) telegram.InvokeFunc {
	var patience time.Duration
	for attempt := range m.max {
		patience += telegramRetryDelay(attempt)
	}
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		var last error // the transient Telegram error being retried
		var waited time.Duration
		var awaited <-chan struct{}
		if _, chunk := input.(*tg.UploadGetFileRequest); chunk {
			awaited = triesOf(ctx).awaited()
		}
		for attempt := 0; ; attempt++ {
			if err := ctx.Err(); err != nil {
				return deadlineWithCause(err, last)
			}
			err := next.Invoke(ctx, input, output)
			if err == nil {
				return nil
			}
			if ctx.Err() != nil {
				return deadlineWithCause(ctx.Err(), last)
			}
			if !errors.Is(err, errSaveUnanswered) && !isLostFileTransfer(input, err) && !isTransientTelegramError(err) {
				return deadlineWithCause(err, last)
			}
			// A transient failure can arrive after Telegram already applied
			// the request. Retrying an RPC without an idempotency token would
			// apply it twice.
			if !isRetryableRPC(input) {
				return err
			}
			last = err
			clientID, _ := ClientID(ctx)
			log := slog.Default()
			if id := middleware.GetReqID(ctx); id != "" {
				log = log.With("request_id", id)
			}
			if waited >= patience {
				log.LogAttrs(ctx, slog.LevelWarn, "telegram.rpc_retry_exhausted", append([]slog.Attr{
					slog.Int64("client_id", clientID), slog.Int("attempts", attempt),
				}, logging.ErrorAttrs(err)...)...)
				return err
			}
			delay := telegramRetryDelay(attempt)
			if awaited != nil && attempt > 0 {
				delay = aheadRetryDelay
			}
			delay = min(delay, patience-waited)
			log.DebugContext(ctx, "telegram.rpc_retry",
				"client_id", clientID,
				"attempt", attempt+1,
				"delay", delay,
				"error", err,
			)
			paused := time.Now()
			if err := pauseBeforeRetry(ctx, delay, awaited); err != nil {
				return deadlineWithCause(err, last)
			}
			waited += min(delay, time.Since(paused))
		}
	}
}

// pauseBeforeRetry waits for delay, and from the moment that awaited is closed for no more than
// awaitedRetryDelay in all.
func pauseBeforeRetry(ctx context.Context, delay time.Duration, awaited <-chan struct{}) error {
	started := time.Now()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		case <-awaited:
			awaited = nil
			timer.Reset(min(delay, awaitedRetryDelay) - time.Since(started))
		}
	}
}

// deadlineWithCause keeps the Telegram error that was being retried when the caller's deadline
// ran out, so "Timeout" (-503) and friends aren't reported as a bare context deadline. A cancel
// stays a plain cancel: nobody is waiting for the reason.
func deadlineWithCause(ctxErr, last error) error {
	if errors.Is(ctxErr, context.DeadlineExceeded) && last != nil {
		return &retryDeadlineError{last: last, deadline: ctxErr}
	}
	return ctxErr
}

// retryDeadlineError is a deadline that ran out while a Telegram error was being retried: it
// reads as that error and matches both (errors.Is context.DeadlineExceeded, tgerr.As).
type retryDeadlineError struct{ last, deadline error }

func (e *retryDeadlineError) Error() string {
	return e.last.Error() + " (retried until the deadline)"
}

func (e *retryDeadlineError) Unwrap() []error { return []error{e.deadline, e.last} }

func telegramRetryDelay(attempt int) time.Duration {
	delay := 500 * time.Millisecond
	const maxDelay = 10 * time.Second
	for i := 0; i < attempt && delay < maxDelay; i++ {
		delay *= 2
	}
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func isTransientTelegramError(err error) bool {
	if tgerr.Is(err, transientTelegramErrors...) {
		return true
	}
	message := strings.ToLower(err.Error())
	for _, fragment := range transientTelegramMessages {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

func newRetryMiddleware(max int) (telegram.Middleware, error) {
	if max < 0 {
		return nil, fmt.Errorf("Telegram retry count cannot be negative")
	}
	return retryMiddleware{max: max}, nil
}
