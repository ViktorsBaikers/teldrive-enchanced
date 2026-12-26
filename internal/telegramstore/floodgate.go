package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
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

type floodDeadline struct {
	until  time.Time
	cause  error         // the FLOOD_WAIT that set until
	logged time.Duration // the longest answer of this wait
}

// floodGate holds one Telegram account's FLOOD_WAIT deadlines, one per RPC
// method TypeID, as Telegram scopes the wait to the method. Every client and
// pooled invoker of the account waits on it, so no request of a flooded method
// is sent before Telegram's wait has passed, while other methods proceed.
type floodGate struct {
	accountID int64
	clock     floodClock
	maxWait   time.Duration // zero: no limit
	mu        sync.Mutex
	deadlines map[uint32]floodDeadline // only methods whose wait has not passed

	// rate is how many upload.getFile a second a bot should send, zero for any number.
	// Telegram takes a burst and then a steady number a second from each bot, and refuses
	// all requests for a second or two when there are more.
	rate  int
	spent float64 // requests that the rate has not made up for yet
	since time.Time
}

func (g *floodGate) spend(key uint32) {
	if key != tg.UploadGetFileRequestTypeID || g.rate <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.recover()
	g.spent++
}

func (g *floodGate) recover() {
	now := g.clock.now()
	g.spent = max(0, g.spent-now.Sub(g.since).Seconds()*float64(g.rate))
	g.since = now
}

// burst is how many requests may go out at once: those of half a second.
func (g *floodGate) burst() float64 { return max(1, float64(g.rate)/2) }

// pause is how long the account should send no upload.getFile to stay within its rate.
func (g *floodGate) pause() time.Duration {
	if g.rate <= 0 {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.recover()
	return time.Duration(math.Ceil(max(0, g.spent+1-g.burst()) / float64(g.rate) * float64(time.Second)))
}

// take spends one upload.getFile if the rate allows it now.
func (g *floodGate) take() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.recover()
	if g.spent+1 > g.burst() {
		return false
	}
	g.spent++
	return true
}

func newFloodGate(accountID int64, clock floodClock, maxWait time.Duration) *floodGate {
	return &floodGate{accountID: accountID, clock: clock.orSystem(), maxWait: maxWait, deadlines: make(map[uint32]floodDeadline)}
}

// rpcKey is the method TypeID a flood wait applies to.
func rpcKey(input bin.Encoder) uint32 {
	if typed, ok := input.(interface{ TypeID() uint32 }); ok {
		return typed.TypeID()
	}
	return 0
}

func (g *floodGate) remaining(key uint32) (time.Duration, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	entry, ok := g.deadlines[key]
	if !ok {
		return 0, nil
	}
	d := entry.until.Sub(g.clock.now())
	if d <= 0 {
		delete(g.deadlines, key)
	}
	return d, entry.cause
}

// end is when the last flood wait of the account passes, or the zero time.
func (g *floodGate) end() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	var end time.Time
	for _, entry := range g.deadlines {
		if entry.until.After(end) && entry.until.After(g.clock.now()) {
			end = entry.until
		}
	}
	return end
}

// Wait blocks until the method's flood wait has passed, plus a small jitter so
// waiters do not wake together. A wait above maxWait fails at once with a
// FLOOD_WAIT of the time that is left; one that would outlast ctx fails at once with
// context.DeadlineExceeded.
func (g *floodGate) Wait(ctx context.Context, key uint32) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, cause := g.remaining(key)
		if d <= 0 {
			return nil
		}
		if g.maxWait > 0 && d > g.maxWait {
			if answer, ok := tgerr.As(cause); ok { // callers sleep as long as the answer says
				cause = tgerr.New(answer.Code, fmt.Sprintf("%s_%d", answer.Type, int64((d+time.Second-1)/time.Second)))
			}
			return fmt.Errorf("telegram account flood wait %s left: %w", d.Round(time.Second), &notedFlood{cause})
		}
		if deadline, ok := ctx.Deadline(); ok && deadline.Before(g.clock.now().Add(d)) {
			return context.DeadlineExceeded
		}
		if err := g.clock.sleep(ctx, d+g.clock.jitter(min(time.Second, d/10))); err != nil {
			return err
		}
	}
}

// Note records a FLOOD_WAIT of d.
func (g *floodGate) Note(key uint32, d time.Duration) {
	g.note(key, d, tgerr.New(420, fmt.Sprintf("FLOOD_WAIT_%d", d/time.Second)))
}

// note reports whether a wait began or got longer than Telegram had said. The other requests
// that were on their way are told a slightly later end each: they belong to the same wait.
func (g *floodGate) note(key uint32, d time.Duration, cause error) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock.now()
	for k, entry := range g.deadlines {
		if !entry.until.After(now) {
			delete(g.deadlines, k)
		}
	}
	entry := g.deadlines[key]
	longer := d > entry.logged
	if until := now.Add(d); until.After(entry.until) {
		g.deadlines[key] = floodDeadline{until: until, cause: cause, logged: max(d, entry.logged)}
	}
	return longer
}

// Middleware waits on the gate before each send and notes every FLOOD_WAIT.
// maxWait and maxRetries of zero mean no limit, like floodwait.SimpleWaiter.
// Lifecycle deletes are sent once: their retry belongs to the lifecycle policy.
func (g *floodGate) Middleware(maxWait time.Duration, maxRetries int, log *slog.Logger) telegram.Middleware {
	return telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
		return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			slot, ok := ctx.Value(floodGateSlotKey{}).(*floodGateSlot)
			if ok {
				slot.gate.Store(g)
				if slot.session != nil {
					slot.session.gate.Store(g)
				}
			}
			key := rpcKey(input)
			if ok {
				slot.maxRetries.Store(int64(maxRetries))
			}
			failFast := failsFast(ctx, key)
			var last error // the FLOOD_WAIT being waited out
			for retries := 0; ; retries++ {
				if err := g.admit(ctx, key); err != nil {
					return deadlineWithCause(err, last)
				}
				err := next.Invoke(ctx, input, output)
				d, ok := tgerr.AsFloodWait(err)
				if !ok {
					return err
				}
				_ = g.noteAnswer(ctx, input, err, log)
				if failFast {
					return &floodedError{cause: err}
				}
				if d > lookupPatience && impatientLookup(ctx, key) {
					return &notedFlood{err}
				}
				if isLifecycleRPC(input) || (maxWait > 0 && d > maxWait) || (maxRetries > 0 && retries >= maxRetries) {
					return err
				}
				last = err
			}
		}
	})
}

// notedFlood marks an answer that the gate knows already. It can come back to the
// gate, even after its wait has passed, and must not start another one.
type notedFlood struct{ error }

func (e *notedFlood) Unwrap() error { return e.error }

// noteAnswer records err if it is a new FLOOD_WAIT, logs each wait once, and returns err marked.
func (g *floodGate) noteAnswer(ctx context.Context, input bin.Encoder, err error, log *slog.Logger) error {
	d, ok := tgerr.AsFloodWait(err)
	if _, noted := errors.AsType[*notedFlood](err); !ok || noted {
		return err
	}
	if g.note(rpcKey(input), d, err) {
		log.WarnContext(ctx, "telegram.flood_wait",
			"account_id", g.accountID,
			"wait_seconds", int64(d/time.Second),
			"rpc_type", rpcType(input),
		)
	}
	return &notedFlood{err}
}

func failsFast(ctx context.Context, key uint32) bool {
	slot, ok := ctx.Value(floodGateSlotKey{}).(*floodGateSlot)
	return ok && slot.failFast && key == tg.UploadGetFileRequestTypeID
}

type impatientLookupKey struct{}

// WithoutFloodWait lets a request for messages or for the history of a channel return a FLOOD_WAIT
// above lookupPatience at once.
func WithoutFloodWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, impatientLookupKey{}, true)
}

// lookupPatience is the longest flood wait of a lookup while another account may know the document.
const lookupPatience = 2 * time.Second

func impatientLookup(ctx context.Context, key uint32) bool {
	return (key == tg.ChannelsGetMessagesRequestTypeID || key == tg.MessagesGetHistoryRequestTypeID) && ctx.Value(impatientLookupKey{}) != nil
}

// admit waits until the request may be sent, or refuses it.
func (g *floodGate) admit(ctx context.Context, key uint32) error {
	if impatientLookup(ctx, key) {
		if left, cause := g.remaining(key); left > lookupPatience {
			return &notedFlood{cause}
		}
	}
	if failsFast(ctx, key) {
		if left, cause := g.remaining(key); left > 0 {
			return &floodedError{cause: &notedFlood{cause}}
		}
		return ctx.Err() // Wait would block if a flood has been noted since
	}
	return g.Wait(ctx, key)
}

// again asks the gate before each send of the retry middleware around it: another
// request may have met a flood during the pause before a retry.
func (g *floodGate) again(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		if err := g.admit(ctx, rpcKey(input)); err != nil {
			return err
		}
		if taken, ok := ctx.Value(takenKey{}).(*atomic.Bool); !ok || !taken.CompareAndSwap(true, false) {
			g.spend(rpcKey(input))
		}
		return next.Invoke(ctx, input, output)
	}
}

func rpcType(input bin.Encoder) string {
	if named, ok := input.(interface{ TypeName() string }); ok {
		return named.TypeName()
	}
	return fmt.Sprintf("%T", input)
}

type floodGateSlotKey struct{}

// takenKey holds whether the next upload.getFile of the context is counted already.
type takenKey struct{}

// floodGateSlot learns the gate of the account that served a request, so a
// caller can wait for a method's flood outside its per-attempt timeout.
type floodGateSlot struct {
	gate       atomic.Pointer[floodGate]
	maxRetries atomic.Int64
	// failFast makes upload.getFile return a floodedError instead of waiting, so
	// that the caller can send it on another account.
	failFast bool
	owner    bool           // the user's own account, which the rate is not for
	session  *floodGateSlot // learns the gate too, for the next range of the client
}

// floodedError reports that the account must wait before it may send the request.
type floodedError struct{ cause error }

func (e *floodedError) Error() string { return e.cause.Error() }
func (e *floodedError) Unwrap() error { return e.cause }

// remaining is how long the account must, or to stay within its rate should, still wait before upload.getFile.
func (s *floodGateSlot) remaining() time.Duration {
	g := s.gate.Load()
	if g == nil {
		return 0
	}
	left, _ := g.remaining(tg.UploadGetFileRequestTypeID)
	return max(left, s.pause(g))
}

// take spends one request of the account's rate. It reports false when the account should wait
// first, and counted when the request must not be counted again.
func (s *floodGateSlot) take() (ok, counted bool) {
	g := s.gate.Load()
	if g == nil || g.rate <= 0 || s.owner {
		return true, false
	}
	counted = g.take()
	return counted, counted
}

// waitTurn waits until upload.getFile may be sent and, with counted, has spent it.
func (s *floodGateSlot) waitTurn(ctx context.Context) (counted bool, err error) {
	for {
		if err = s.Wait(ctx, tg.UploadGetFileRequestTypeID); err != nil {
			return false, err
		}
		if ok, counted := s.take(); ok {
			return counted, nil
		}
	}
}

func (s *floodGateSlot) pause(g *floodGate) time.Duration {
	if s.owner {
		return 0
	}
	return g.pause()
}

func (s *floodGateSlot) Wait(ctx context.Context, key uint32) error {
	if g := s.gate.Load(); g != nil {
		if pause := s.pause(g); pause > 0 && key == tg.UploadGetFileRequestTypeID {
			if err := g.clock.sleep(ctx, pause); err != nil {
				return err
			}
		}
		return g.Wait(ctx, key)
	}
	return ctx.Err()
}
