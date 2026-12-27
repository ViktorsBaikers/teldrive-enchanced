package telegramstore

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/pool"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

// redialInterval is the shortest time between the starts of repeated dials for
// one connection that keeps failing.
const redialInterval = time.Second

// minRedialInterval keeps an instant failure, such as a refused dial, from
// spinning while a caller waits. The remote side was seen to end connections of
// healthy reads 7 ms after their dial, not earlier.
const minRedialInterval = 5 * time.Millisecond

// sendLimit lets one message, at most a 512 KiB file part, through a link of 9 KiB/s, about the slowest gotd expects.
const sendLimit = 60 * time.Second

// errSendTimeout is transient for retryMiddleware, which looks for "timeout".
var errSendTimeout = error(logging.Reason("Telegram send timeout"))

// redialPacer paces the dials of one client. A gotd pool replaces a connection
// that died while opening at once and without end, also when no caller waits for
// it. The failure may be the dial or anything later, such as the key exchange,
// so every connection that ends within redialInterval of its dial counts as
// failed. The first redial after a failure is immediate; the next ones wait,
// but hardly while a caller waits for a connection (see pause): healthy
// connections also end right after their dial, and look the same here.
type redialPacer struct {
	resolver dcs.Resolver
	account  int64 // for the log
	mu       sync.Mutex
	failed   map[int][]failedDial // by DC, negative for its media-only addresses; each delays one later dial
	media    map[int]*mediaWatch  // by DC
	waiting  int                  // callers without a connection
	since    time.Time            // start of waiting, or the last sign that requests get through
	changed  chan struct{}        // closed when waiting starts or ends, or since moves
	started  func()               // ends the wait of start
}

// bytesSentKey holds a function that a connection calls whenever the system has taken
// bytes of a file part to send from it.
type bytesSentKey struct{}

type failedDial struct {
	failures int // in a row
	dialed   time.Time
}

func newRedialPacer(resolver dcs.Resolver) *redialPacer {
	return &redialPacer{resolver: resolver, failed: make(map[int][]failedDial), media: make(map[int]*mediaWatch), changed: make(chan struct{})}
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
	p.mu.Lock()
	watch := p.media[dc]
	p.mu.Unlock()
	var dial *mediaDial
	if watch != nil {
		dial = watch.dialing()
	}
	if watch != nil {
		ctx = context.WithValue(ctx, bytesSentKey{}, watch.bytesSent)
	}
	conn, err := p.dial(ctx, -dc, list, func(ctx context.Context, _ int, list dcs.List) (transport.Conn, error) {
		return p.resolver.MediaOnly(ctx, dc, list)
	})
	if watch != nil {
		watch.dialed(ctx, dial, err)
		if err == nil {
			conn = &watchedConn{Conn: conn, watch: watch, dial: dial}
		}
	}
	return conn, err
}

// watchMedia lets watch see the dials to the media-only addresses of dc until
// the returned function is called.
func (p *redialPacer) watchMedia(dc int, watch *mediaWatch) (end func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.media[dc] = watch
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.media[dc] == watch { // else the next attempt has begun
			delete(p.media, dc)
		}
	}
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
		p.logFailedDial(ctx, dc, time.Since(failure.dialed), err)
		p.add(dc, failure)
		return nil, err
	}
	return &pacedConn{Conn: conn, ended: sync.OnceFunc(func() { p.add(dc, failure) }), limit: sendLimit, writing: make(chan struct{}, 1)}, nil
}

// logFailedDial tells an address that refuses at once from one that never answers.
func (p *redialPacer) logFailedDial(ctx context.Context, dc int, took time.Duration, err error) {
	result := "failed"
	switch {
	case errors.Is(err, context.Canceled):
		result = "canceled"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, syscall.ETIMEDOUT):
		result = "no_answer"
	case errors.Is(err, syscall.ECONNREFUSED):
		result = "refused"
	}
	slog.LogAttrs(ctx, slog.LevelDebug, "telegram.dial_failed", append([]slog.Attr{
		slog.Int64("client_id", p.account), slog.Int("dc", max(dc, -dc)), slog.Bool("media_only", dc < 0),
		slog.String("result", result), slog.Duration("took", took),
	}, logging.ErrorAttrs(err)...)...)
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
	ended   func()
	limit   time.Duration // of one Send
	writing chan struct{} // holds the running Send
	closed  atomic.Bool
}

// Send bounds a write that blocks because the link is dead: gotd has no limit
// for it, and waits for the blocked request before it closes the connection.
// Any unfinished write closes the connection, as it may have left a part of a
// message on it. The limit does not include the wait for other writes.
func (c *pacedConn) Send(ctx context.Context, b *bin.Buffer) error {
	select {
	case c.writing <- struct{}{}:
		defer func() { <-c.writing }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.closed.Load() {
		return pool.ErrConnDead // nothing was written: gotd sends it on another connection
	}
	sendCtx, cancel := context.WithTimeout(ctx, c.limit)
	defer cancel()
	stop := context.AfterFunc(sendCtx, func() { _ = c.Close() })
	// Without the deadline, which could end the write just before sendCtx does.
	err := c.Conn.Send(context.WithoutCancel(ctx), b)
	if stop() && err == nil {
		return nil
	}
	_ = c.Close()
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case sendCtx.Err() != nil:
		return errSendTimeout
	default:
		return err
	}
}

func (c *pacedConn) Close() error {
	c.closed.Store(true)
	c.ended()
	return c.Conn.Close()
}
