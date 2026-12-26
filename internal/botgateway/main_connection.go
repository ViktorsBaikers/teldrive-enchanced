package botgateway

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

const (
	// mainLookupLimit is how long a lookup waits for its answer on the main connection
	// before it goes to the pool as well. gotd notices a silent connection only after up
	// to a minute. On a slow link the limit is mainLookupFactor times the last answer time.
	mainLookupLimit  = 3 * time.Second
	mainLookupFactor = 3
	mainLookupMax    = 10 * time.Second // less than telegramstore gives a lookup, or the pool gets none
	// mainSilentPause is how long the lookups avoid a silent main connection. One that is
	// still up after it has answered a ping, so only that lookup was lost.
	mainSilentPause = time.Minute
)

// mainConnection sends the lookups of a reading client over its main connection. Files
// come from other addresses or DCs, so a pool would connect to the home DC only for
// lookups, where Telegram allows a login key one session. While the main connection is
// broken or silent the pool is quicker: gotd waits up to 15 s before it connects again.
type mainConnection struct {
	ctx     context.Context // of the client
	observe func(error)     // sees every result, also that of a lookup for which nobody waits

	session atomic.Pointer[mainSession]
	took    atomic.Int64 // the last answer time
}

// mainSession is the main connection from one loss to the next.
type mainSession struct {
	up     context.Context
	lose   context.CancelFunc
	silent atomic.Pointer[time.Time] // when a lookup had no answer in time, nil once one has come
}

func (s *mainSession) avoid() {
	now := time.Now()
	s.silent.Store(&now)
}

func (s *mainSession) avoided() bool {
	since := s.silent.Load()
	return since != nil && time.Since(*since) < mainSilentPause
}

func newMainConnection(ctx context.Context, observe func(error)) *mainConnection {
	m := &mainConnection{ctx: ctx, observe: observe}
	m.connect()
	return m
}

func (m *mainConnection) connect() {
	session := &mainSession{}
	session.up, session.lose = context.WithCancel(m.ctx)
	m.session.Store(session)
}

func (m *mainConnection) state(state telegram.ConnectionState) {
	switch state {
	case telegram.ConnectionStateReady:
		if m.session.Load().up.Err() != nil {
			m.connect()
		}
	case telegram.ConnectionStateDisconnected:
		m.session.Load().lose()
	}
}

func answered(err error) bool {
	_, failed := tgerr.As(err)
	return err == nil || failed
}

// learn returns a context whose requests tell their answer time.
func (m *mainConnection) learn(ctx context.Context) context.Context {
	return telegramstore.WithSendObserver(ctx, m.sent)
}

func (m *mainConnection) sent() func(error) {
	started := time.Now()
	return func(err error) {
		if answered(err) {
			m.took.Store(int64(time.Since(started)))
		}
	}
}

func (m *mainConnection) limit(ctx context.Context) time.Duration {
	limit := min(max(mainLookupLimit, mainLookupFactor*time.Duration(m.took.Load())), mainLookupMax)
	if deadline, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(deadline)/2) // the pool gets the other half
	}
	return limit
}

// rawAnswer keeps the answer undecoded: two tries must not write into the output of one caller.
type rawAnswer []byte

func (a *rawAnswer) Decode(b *bin.Buffer) error {
	*a = b.Copy()
	return nil
}

func (m *mainConnection) lookup(ctx context.Context, client, pool tg.Invoker, input bin.Encoder, output bin.Decoder) error {
	session := m.session.Load()
	if session.up.Err() == nil && !session.avoided() {
		if done, err := m.try(ctx, session, client, input, output); done {
			return err
		}
	}
	return pool.Invoke(m.learn(ctx), input, output)
}

// try reports false when the lookup has to go to the pool. Then the request may stay on
// the way: its answer shows that the connection is only slow.
func (m *mainConnection) try(ctx context.Context, session *mainSession, client tg.Invoker, input bin.Encoder, output bin.Decoder) (bool, error) {
	tryCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	if deadline, ok := ctx.Deadline(); ok {
		stop()
		tryCtx, stop = context.WithDeadline(context.WithoutCancel(ctx), deadline)
	}
	unwatch := context.AfterFunc(session.up, stop) // gotd would send it again over the next connection
	var mu sync.Mutex
	var sending, abandoned bool
	late := make(chan struct{})
	tryCtx = telegramstore.WithSendObserver(tryCtx, func() func(error) {
		mu.Lock()
		defer mu.Unlock()
		if abandoned {
			stop() // it is a repetition, which the pool makes already
		}
		sending = true
		done := m.sent()
		timer := time.AfterFunc(m.limit(ctx), func() {
			mu.Lock()
			defer mu.Unlock()
			if sending && !abandoned {
				abandoned = true
				session.avoid()
				close(late)
			}
		})
		return func(err error) {
			timer.Stop()
			done(err)
			mu.Lock()
			defer mu.Unlock()
			sending = false
			if answered(err) {
				session.silent.Store(nil)
			}
		}
	})
	var answer rawAnswer
	result := make(chan error, 1)
	go func() {
		defer stop()
		defer unwatch()
		err := client.Invoke(tryCtx, input, &answer)
		m.observe(err)
		result <- err
	}()
	select {
	case err := <-result:
		switch {
		case err == nil:
			return true, output.Decode(&bin.Buffer{Buf: answer})
		case answered(err) || ctx.Err() != nil || session.up.Err() == nil:
			return true, err
		default: // the connection is lost, perhaps because the client ended
			return m.ctx.Err() != nil, context.Cause(m.ctx)
		}
	case <-late:
		return false, nil
	case <-ctx.Done():
		stop()
		return true, ctx.Err()
	}
}
