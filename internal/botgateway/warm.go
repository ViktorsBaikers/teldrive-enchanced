package botgateway

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/gotd/td/tg"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	// warmIdle spans the gap between two uploads.
	warmIdle = 30 * time.Second
	// warmRest spreads the messages over the bots: Telegram lets a bot send about 20 a minute to one chat.
	warmRest = 3 * time.Second
	// warmCheck is the time for one answer before an idle client gets work. An upload on
	// connections that have died silently hangs until their pings fail, about a minute.
	warmCheck = 2 * time.Second
)

var errWarmSilent = errors.New("no answer on the idle connections")

// warmClient runs one work at a time. It stays open for warmIdle after an upload
// that succeeded, and ends after anything else.
type warmClient struct {
	userID      int64
	connections int
	cancel      context.CancelCauseFunc
	works       chan *warmWork // with room for the one of the caller that has taken the client
	ended       chan struct{}
	err         error     // set before ended is closed
	panicked    string    // like err
	idleSince   time.Time // guarded by the mutex of botLoad
}

type warmWork struct {
	caller    context.Context
	fn        func(context.Context, *tg.Client) error
	upload    bool
	release   func() bool   // the caller cannot end the client any more; false if it has ended it
	started   bool          // read it only after the client has ended
	succeeded chan struct{} // closed, unless the client ended before
}

// workContext is the context of the client, which ends the work, with the values of
// the caller. The client itself never sees it, so nothing stays for the next caller.
type workContext struct {
	context.Context
	caller context.Context
}

func (c workContext) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.caller.Value(key)
}

// runWarm runs fn on client, which is no longer idle, or on a new one if it is nil.
func (r *UploadAwareRunner) runWarm(ctx context.Context, client *warmClient, userID int64, operation telegramstore.Operation, bot *sqlcgen.Bot, connections int, failFast bool, fn func(context.Context, *tg.Client) error) error {
	warm := client != nil
	if !warm {
		clientCtx, cancel := context.WithCancelCause(context.Background())
		client = &warmClient{userID: userID, connections: connections, cancel: cancel, works: make(chan *warmWork, 1), ended: make(chan struct{})}
		stopped := r.load.running(bot.BotID)
		go func() {
			defer close(client.ended)
			defer stopped()
			defer func() {
				if cause := recover(); cause != nil {
					client.panicked = fmt.Sprintf("%v\n\n%s", cause, debug.Stack())
				}
			}()
			client.err = r.runBot(clientCtx, userID, bot, connections, failFast, false, func(ctx context.Context, api *tg.Client) error {
				return client.serve(ctx, api, &r.load, bot.BotID)
			})
		}()
	}
	release := context.AfterFunc(ctx, func() { client.cancel(context.Cause(ctx)) })
	defer release()
	work := &warmWork{caller: ctx, fn: fn, upload: operation == telegramstore.OperationUpload, release: release, succeeded: make(chan struct{})}
	client.works <- work
	select {
	case <-work.succeeded:
		return nil
	case <-client.ended:
	}
	select {
	case <-work.succeeded:
		return nil
	default:
		if client.panicked != "" {
			panic(client.panicked) // on the goroutine of the caller, where the server recovers
		}
		if warm && !work.started {
			return r.runOnBot(ctx, userID, operation, bot, connections, failFast, fn)
		}
		return client.err
	}
}

func (c *warmClient) serve(ctx context.Context, api *tg.Client, load *botLoad, botID int64) error {
	for expired := (<-chan time.Time)(nil); ; {
		select {
		case work := <-c.works:
			if expired != nil {
				// A request that is cancelled without an answer returns late; the end of its client is quick.
				late := time.AfterFunc(warmCheck, func() { c.cancel(errWarmSilent) })
				_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
				if !late.Stop() && err == nil {
					err = errWarmSilent // the answer came, but the client ends already
				}
				if err != nil {
					return err
				}
			}
			work.started = true
			if err := work.fn(workContext{ctx, work.caller}, api); err != nil {
				return err
			}
			idle := work.upload && work.release() && load.setIdle(botID, c)
			close(work.succeeded)
			if !idle {
				return nil
			}
			expired = time.After(warmIdle)
		case <-expired:
			if load.takeIdle(botID, c.userID, c.connections) != nil {
				return nil
			} // else its next work comes just now
		case <-ctx.Done():
			if expired != nil { // else the offer is that of another client
				load.takeIdle(botID, c.userID, c.connections) // do not offer an ended client
			}
			return context.Cause(ctx)
		}
	}
}

// setIdle offers the client for the next work, unless the bot has another client.
func (l *botLoad) setIdle(botID int64, client *warmClient) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.clients[botID] > 1 {
		return false
	}
	if l.idle == nil {
		l.idle = make(map[int64]*warmClient)
	}
	client.idleSince = time.Now()
	l.idle[botID] = client
	return true
}

// takeIdle returns the idle client of the bot. One that does not fit has to end.
func (l *botLoad) takeIdle(botID, userID int64, connections int) *warmClient {
	l.mu.Lock()
	defer l.mu.Unlock()
	client := l.idle[botID]
	delete(l.idle, botID)
	if client != nil && (client.userID != userID || client.connections < connections) {
		client.cancel(nil)
		return nil
	}
	return client
}
