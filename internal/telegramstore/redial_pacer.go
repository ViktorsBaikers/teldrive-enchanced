package telegramstore

import (
	"context"
	"sync"
	"time"

	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/transport"
)

// redialInterval is the shortest time between the starts of repeated dials for
// one connection that keeps failing.
const redialInterval = time.Second

// waitedRedialInterval replaces redialInterval while a caller waits. It only
// keeps an instant failure, such as a refused dial, from spinning: Telegram was
// seen to end connections of healthy reads 9 ms after their dial, not earlier.
const waitedRedialInterval = 5 * time.Millisecond

// redialPacer paces the dials of one client. A gotd pool replaces a connection
// that died while opening at once and without end, also when no caller waits for
// it. The failure may be the dial or anything later, such as the key exchange,
// so every connection that ends within redialInterval of its dial counts as
// failed. The first redial after a failure is immediate; the next ones wait,
// but only while no caller waits for a connection: healthy connections also end
// right after their dial, and a transport cannot tell the two apart.
type redialPacer struct {
	resolver dcs.Resolver
	mu       sync.Mutex
	failed   map[int][]failedDial // by DC; each delays one later dial
	waiting  int                  // callers without a connection
	wake     chan struct{}        // closed while waiting > 0
	pooled   func()               // ends the wait that newClient starts
}

type failedDial struct {
	failures int // in a row
	retryAt  time.Time
}

func newRedialPacer(resolver dcs.Resolver) *redialPacer {
	return &redialPacer{resolver: resolver, failed: make(map[int][]failedDial), wake: make(chan struct{})}
}

// wait records that a caller starts or ends to wait for a connection. The start
// also ends the current pauses: the caller may need one of those connections.
func (p *redialPacer) wait(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on {
		if p.waiting++; p.waiting == 1 {
			close(p.wake)
		}
	} else if p.waiting--; p.waiting == 0 {
		p.wake = make(chan struct{})
	}
}

// pause waits for d, or only for least when a caller waits for a connection.
func (p *redialPacer) pause(ctx context.Context, d, least time.Duration) error {
	started := time.Now()
	if err := sleepContext(ctx, least); err != nil {
		return err
	}
	p.mu.Lock()
	wake := p.wake
	p.mu.Unlock()
	timer := time.NewTimer(d - time.Since(started))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-wake:
	case <-timer.C:
	}
	return nil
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
		pause := time.Until(last.retryAt)
		least := pause - redialInterval + waitedRedialInterval
		if deadline, ok := ctx.Deadline(); ok {
			// The dial timeout also covers the pause: keep half of it to connect.
			pause = min(pause, time.Until(deadline)/2)
		}
		if err := p.pause(ctx, pause, min(pause, least)); err != nil {
			return nil, err
		}
	}
	failure := failedDial{failures: last.failures + 1, retryAt: time.Now().Add(redialInterval)}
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
	if time.Now().Before(failure.retryAt) {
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
		if !now.Before(failure.retryAt) {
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
