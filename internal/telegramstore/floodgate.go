package telegramstore

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type floodClock struct {
	now    func() time.Time
	sleep  func(context.Context, time.Duration) error
	jitter func(limit time.Duration) time.Duration
}

func (c floodClock) orSystem() floodClock {
	if c.now == nil {
		c.now = time.Now
	}
	if c.sleep == nil {
		c.sleep = sleepContext
	}
	if c.jitter == nil {
		c.jitter = func(limit time.Duration) time.Duration { return rand.N(limit + 1) }
	}
	return c
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// floodGate holds one Telegram account's FLOOD_WAIT deadline. Every client
// and pooled invoker of the account waits on it, so no request of the account
// is sent before Telegram's wait has passed.
type floodGate struct {
	accountID int64
	clock     floodClock
	maxWait   time.Duration // zero: no limit
	mu        sync.Mutex
	until     time.Time
	cause     error // the FLOOD_WAIT that set until
}

func newFloodGate(accountID int64, clock floodClock, maxWait time.Duration) *floodGate {
	return &floodGate{accountID: accountID, clock: clock.orSystem(), maxWait: maxWait}
}

func (g *floodGate) remaining() (time.Duration, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.until.Sub(g.clock.now()), g.cause
}

// Wait blocks until the account's flood wait has passed, plus a small jitter so
// waiters do not wake together. A wait above maxWait fails at once with the
// noted FLOOD_WAIT; one that would outlast ctx fails at once with
// context.DeadlineExceeded.
func (g *floodGate) Wait(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, cause := g.remaining()
		if d <= 0 {
			return nil
		}
		if g.maxWait > 0 && d > g.maxWait {
			return fmt.Errorf("telegram account flood wait %s left: %w", d.Round(time.Second), cause)
		}
		if deadline, ok := ctx.Deadline(); ok && deadline.Before(g.clock.now().Add(d)) {
			return context.DeadlineExceeded
		}
		if err := g.clock.sleep(ctx, d+g.clock.jitter(min(time.Second, d/10))); err != nil {
			return err
		}
	}
}

// Note records a FLOOD_WAIT of d and reports whether it moved the deadline.
func (g *floodGate) Note(d time.Duration) (extended bool) {
	return g.note(d, tgerr.New(420, fmt.Sprintf("FLOOD_WAIT_%d", d/time.Second)))
}

func (g *floodGate) note(d time.Duration, cause error) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	until := g.clock.now().Add(d)
	if !until.After(g.until) {
		return false
	}
	g.until, g.cause = until, cause
	return true
}

// Middleware waits on the gate before each send and notes every FLOOD_WAIT.
// maxWait and maxRetries of zero mean no limit, like floodwait.SimpleWaiter.
// Lifecycle deletes are sent once: their retry belongs to the lifecycle policy.
func (g *floodGate) Middleware(maxWait time.Duration, maxRetries int, log *slog.Logger) telegram.Middleware {
	return telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
		return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			if slot, ok := ctx.Value(floodGateSlotKey{}).(*floodGateSlot); ok {
				slot.gate.Store(g)
			}
			var last error // the FLOOD_WAIT being waited out
			for retries := 0; ; retries++ {
				if err := g.Wait(ctx); err != nil {
					return deadlineWithCause(err, last)
				}
				err := next.Invoke(ctx, input, output)
				d, ok := tgerr.AsFloodWait(err)
				if !ok {
					return err
				}
				if g.note(d, err) {
					log.WarnContext(ctx, "telegram.flood_wait",
						"account_id", g.accountID,
						"wait_seconds", int64(d/time.Second),
						"rpc_type", rpcType(input),
					)
				}
				if isLifecycleRPC(input) || (maxWait > 0 && d > maxWait) || (maxRetries > 0 && retries >= maxRetries) {
					return err
				}
				last = err
			}
		}
	})
}

func rpcType(input bin.Encoder) string {
	if named, ok := input.(interface{ TypeName() string }); ok {
		return named.TypeName()
	}
	return fmt.Sprintf("%T", input)
}

type floodGateSlotKey struct{}

// floodGateSlot learns the gate of the account that served a request, so a
// caller can wait for a flood outside its per-attempt timeout.
type floodGateSlot struct{ gate atomic.Pointer[floodGate] }

func withFloodGateSlot(ctx context.Context) (context.Context, *floodGateSlot) {
	slot := &floodGateSlot{}
	return context.WithValue(ctx, floodGateSlotKey{}, slot), slot
}

func (s *floodGateSlot) Wait(ctx context.Context) error {
	if g := s.gate.Load(); g != nil {
		return g.Wait(ctx)
	}
	return nil
}
