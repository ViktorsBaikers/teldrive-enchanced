package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"golang.org/x/sync/semaphore"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

var errRequestEnded = error(logging.Reason("Telegram request ended before it was sent"))

// cancelSafePool keeps the connections of a gotd pool usable after cancelled
// requests. gotd loses a pool slot when the context of a request ends while the
// connection for it opens, so the pool does not see such a cancel: the caller
// returns at once, and the call goes on until the connection is ready, sends
// nothing, and puts the connection back. There is no time limit, because it
// would lose the slot too; redialPacer keeps a failing open cheap.
type cancelSafePool struct {
	pool  telegram.CloseInvoker
	pacer *redialPacer
	// slots admits as many calls as the pool has connections. It bounds the
	// abandoned calls, and lets further requests wait here, where a cancel is safe.
	slots   *semaphore.Weighted
	size    int64
	otherDC bool // its connections use the login key of another DC than that of the account
	// onReady, if set, is called for every connection that is ready for a call.
	onReady func()

	mu     sync.Mutex
	calls  map[*pooledCall]struct{}
	closed bool
}

func newCancelSafePool(pool telegram.CloseInvoker, size int, pacer *redialPacer) *cancelSafePool {
	return &cancelSafePool{pool: pool, pacer: pacer, slots: semaphore.NewWeighted(int64(size)), size: int64(size), calls: make(map[*pooledCall]struct{})}
}

func (p *cancelSafePool) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if box, ok := output.(*tg.UploadFileBox); ok {
		output = (*fileAnswer)(box)
	}
	p.pacer.wait(true)
	answerTimer, _ := ctx.Value(answerTimerKey{}).(*time.Timer)
	if answerTimer != nil {
		awaitConnection(answerTimer, input)
	}
	if err := p.slots.Acquire(ctx, 1); err != nil {
		p.pacer.wait(false)
		return fmt.Errorf("acquire connection: %w", err)
	}
	callCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	call := &pooledCall{Context: callCtx, cancel: cancel, caller: ctx, input: input, done: make(chan struct{}), pacer: p.pacer, onReady: p.onReady, answerTimer: answerTimer, waiting: true}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.pacer.wait(false)
		cancel()
		p.slots.Release(1)
		return errMigratingPoolClosed
	}
	p.calls[call] = struct{}{}
	p.mu.Unlock()
	go func() {
		defer func() {
			if cause := recover(); cause != nil {
				call.panicked = fmt.Sprintf("%v\n\n%s", cause, debug.Stack())
				if ctx.Err() != nil {
					slog.ErrorContext(ctx, "telegram.pool_panic", "panic", call.panicked) // the caller may be gone
				}
			}
			cancel()
			call.finish()
			p.mu.Lock()
			delete(p.calls, call)
			p.mu.Unlock()
			p.slots.Release(1)
			close(call.done)
		}()
		call.err = p.pool.Invoke(call, call, output)
		if p.otherDC {
			call.err = lostAtOtherDC(call.err)
		}
	}()
	select {
	case <-call.done:
		return call.result()
	case <-ctx.Done():
	}
	if call.abandon() {
		return fmt.Errorf("acquire connection: %w", ctx.Err())
	}
	<-call.done
	err := call.result()
	if errors.Is(err, context.Canceled) {
		return fmt.Errorf("invoke pool: %w", ctx.Err())
	}
	return err
}

// Close closes the pool and waits for its calls, so none outlives the client.
// Calls that open a connection end first: gotd must not open one while it closes.
func (p *cancelSafePool) Close() error {
	var opening []*pooledCall
	p.mu.Lock()
	p.closed = true
	for call := range p.calls {
		if call.stop() {
			opening = append(opening, call)
		}
	}
	p.mu.Unlock()
	for _, call := range opening {
		<-call.done
	}
	err := p.pool.Close()
	_ = p.slots.Acquire(context.Background(), p.size)
	p.slots.Release(p.size)
	return err
}

// pooledCall is both the context and the input of one pool request. The pool
// encodes the input only on a ready connection, and asks for the context error
// before it retries on another one; between the two a cancel is safe.
type pooledCall struct {
	context.Context
	cancel context.CancelFunc
	caller context.Context
	input  bin.Encoder
	done   chan struct{} // closed after err and panicked are set

	err      error
	panicked string

	pacer   *redialPacer
	onReady func()
	// answerTimer, if set, runs while the request is on a connection; see limitAnswers.
	answerTimer *time.Timer

	mu      sync.Mutex
	sent    bool // the request is on a ready connection
	ended   bool // nothing more may be sent, on this or another connection
	waiting bool // the pacer counts the caller as waiting for a connection
}

// setWaiting keeps the pacer up to date. The caller must hold c.mu.
func (c *pooledCall) setWaiting(on bool) {
	if c.waiting != on {
		c.waiting = on
		c.pacer.wait(on)
	}
}

func (c *pooledCall) finish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = true
	c.setWaiting(false)
}

// result returns the outcome of a done call, and raises its panic again on the
// goroutine of the caller.
func (c *pooledCall) result() error {
	if c.panicked != "" {
		panic(c.panicked)
	}
	return c.err
}

// abandon ends the call for its caller. It reports false when the request is
// on a connection; then the call is cancelled and its result must be awaited.
func (c *pooledCall) abandon() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sent {
		c.cancel()
		return false
	}
	c.ended = true
	c.setWaiting(false)
	c.input = nil
	return true
}

// stop ends the call for a closing pool and reports whether it was still
// waiting for a connection. The pool ends a request on a connection itself.
func (c *pooledCall) stop() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ended = true
	c.setWaiting(false)
	if !c.sent {
		c.cancel()
	}
	return !c.sent
}

func (c *pooledCall) Encode(b *bin.Buffer) error {
	if c.onReady != nil {
		c.onReady()
	}
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return errRequestEnded
	}
	if c.answerTimer != nil && !c.sent { // gotd encodes again for every resend
		limit, _ := answerLimit(c.input)
		c.answerTimer.Reset(limit)
	}
	c.sent = true
	c.setWaiting(false)
	c.pacer.progress()
	input := c.input
	c.mu.Unlock()
	return input.Encode(b)
}

func (c *pooledCall) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return context.Canceled
	}
	err := c.Context.Err()
	if err == nil {
		if c.answerTimer != nil && c.sent {
			awaitConnection(c.answerTimer, c.input)
		}
		c.sent = false
		c.setWaiting(true)
	}
	return err
}

// Deadline keeps the caller's deadline for writes to the connection.
func (c *pooledCall) Deadline() (time.Time, bool) { return c.caller.Deadline() }
