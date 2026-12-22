package telegramstore

import (
	"context"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"
)

// redialInterval is the shortest time between the starts of repeated dials for
// one connection that keeps failing.
const redialInterval = time.Second

// minRedialInterval keeps an instant failure, such as a refused dial, from
// spinning while a caller waits. The remote side was seen to end connections of
// healthy reads 7 ms after their dial, not earlier.
const minRedialInterval = 5 * time.Millisecond

// redialPacer paces the dials of one client. A gotd pool replaces a connection
// that died while opening at once and without end, also when no caller waits for
// it. The failure may be the dial or anything later, such as the key exchange,
// so every connection that ends within redialInterval of its dial counts as
// failed. The first redial after a failure is immediate; the next ones wait,
// but hardly while a caller waits for a connection (see pause): healthy
// connections also end right after their dial, and look the same here.
type redialPacer struct {
	resolver dcs.Resolver
	mu       sync.Mutex
	failed   map[int][]failedDial // by DC; each delays one later dial
	waiting  int                  // callers without a connection
	since    time.Time            // start of waiting, or the last sign that requests get through
	changed  chan struct{}        // closed when waiting starts or ends, or since moves
	started  func()               // ends the wait of start
}

type failedDial struct {
	failures int // in a row
	dialed   time.Time
}

func newRedialPacer(resolver dcs.Resolver) *redialPacer {
	return &redialPacer{resolver: resolver, failed: make(map[int][]failedDial), changed: make(chan struct{})}
}

// start counts a caller until started is called: whoever starts a client waits
// for its first connection.
func (p *redialPacer) start() {
	p.wait(true)
	p.started = sync.OnceFunc(func() {
		p.wait(false)
		p.progress()
	})
}

// wait records that a caller starts or ends to wait for a connection. The start
// also shortens the current pauses: the caller may need one of those connections.
func (p *redialPacer) wait(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on {
		if p.waiting++; p.waiting == 1 {
			p.restart()
		}
	} else if p.waiting--; p.waiting == 0 {
		p.restart()
	}
}

// progress records that a request got through, so quick closes are no outage.
func (p *redialPacer) progress() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.restart()
}

// restart lets the current pauses start over. The caller must hold p.mu.
func (p *redialPacer) restart() {
	p.since = time.Now()
	close(p.changed)
	p.changed = make(chan struct{})
}

// observe is the middleware for requests outside a pool of PooledAPI. It cannot
// see when they get a connection, so they count as waiting until they end.
func (p *redialPacer) observe(next tg.Invoker) telegram.InvokeFunc {
	return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		p.wait(true)
		defer p.wait(false)
		p.started()
		err := next.Invoke(ctx, input, output)
		if _, answered := tgerr.As(err); answered || err == nil {
			p.progress()
		}
		return err
	}
}

// pause waits until redialInterval after the failed dial. While a caller waits
// it is shorter, and grows with the time in which no request got through: the
// number of quick closes does not tell an outage from healthy opens.
func (p *redialPacer) pause(ctx context.Context, dialed time.Time) error {
	latest := dialed.Add(redialInterval)
	if deadline, ok := ctx.Deadline(); ok {
		// The dial timeout also covers the pause: keep half of it to connect.
		if half := time.Now().Add(time.Until(deadline) / 2); half.Before(latest) {
			latest = half
		}
	}
	for {
		p.mu.Lock()
		changed, until := p.changed, latest
		if p.waiting > 0 {
			interval := max(minRedialInterval, time.Since(p.since)/10)
			if early := dialed.Add(interval); early.Before(latest) {
				until = early
			}
		}
		p.mu.Unlock()
		timer := time.NewTimer(time.Until(until))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			return nil
		case <-changed:
			timer.Stop()
		}
	}
}

func (p *redialPacer) Primary(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return p.dial(ctx, dc, list, p.resolver.Primary)
}

func (p *redialPacer) MediaOnly(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return p.dial(ctx, dc, list, p.resolver.MediaOnly)
}

func (p *redialPacer) CDN(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return p.dial(ctx, dc, list, p.resolver.CDN)
}

func (p *redialPacer) dial(ctx context.Context, dc int, list dcs.List, open func(context.Context, int, dcs.List) (transport.Conn, error)) (transport.Conn, error) {
	last := p.take(dc)
	if last.failures > 1 {
		if err := p.pause(ctx, last.dialed); err != nil {
			return nil, err
		}
	}
	failure := failedDial{failures: last.failures + 1, dialed: time.Now()}
	conn, err := open(ctx, dc, list)
	if err != nil {
		p.add(dc, failure)
		return nil, err
	}
	return &pacedConn{Conn: conn, ended: sync.OnceFunc(func() { p.add(dc, failure) })}, nil
}

// add records a failure, unless its pause has already passed.
func (p *redialPacer) add(dc int, failure failedDial) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if time.Since(failure.dialed) < redialInterval {
		p.failed[dc] = append(p.failed[dc], failure)
	}
}

// take removes and returns the longest current run of failures. The zero value
// means that there is none.
func (p *redialPacer) take(dc int) failedDial {
	p.mu.Lock()
	defer p.mu.Unlock()
	var last failedDial
	now, kept := time.Now(), p.failed[dc][:0]
	for _, failure := range p.failed[dc] {
		if now.Sub(failure.dialed) >= redialInterval {
			continue
		}
		if failure.failures > last.failures {
			failure, last = last, failure
		}
		if failure.failures > 0 {
			kept = append(kept, failure)
		}
	}
	p.failed[dc] = kept
	return last
}

type pacedConn struct {
	transport.Conn
	ended func()
}

func (c *pacedConn) Close() error {
	c.ended()
	return c.Conn.Close()
}
