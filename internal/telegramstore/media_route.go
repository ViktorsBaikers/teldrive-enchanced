package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/metrics"
)

const (
	// mediaRetry is how long the media-only addresses of a DC are left alone
	// after they failed, as in gotd.
	mediaRetry = 5 * time.Minute
	// mediaOpenLimit leaves the regular addresses the other half of a read attempt.
	mediaOpenLimit = defaultTelegramReadTimeout / 2
	// mediaFailedDials in a row are a failure; one may be bad luck.
	mediaFailedDials = 2
	// mediaResends is how often one attempt is sent again after its connection
	// ended before the answer. Media servers do that under sustained load.
	mediaResends = 5
)

type documentDCKey struct{}

// withDocumentDC tells the pooled API which DC holds the file of a request.
func withDocumentDC(ctx context.Context, dc int) context.Context {
	if dc <= 0 {
		return ctx
	}
	return context.WithValue(ctx, documentDCKey{}, dc)
}

func countDownloadRoute(next tg.Invoker, route string) tg.Invoker {
	return telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		if _, ok := input.(*tg.UploadGetFileRequest); ok {
			metrics.AddTelegramDownloadRequest(route)
		}
		return next.Invoke(ctx, input, output)
	})
}

// mediaFailures are the DCs whose media-only addresses cannot be reached. All
// clients of a factory share them, so that not each one waits for a dead address.
type mediaFailures struct {
	mu      sync.Mutex
	retry   map[int]time.Time
	missing map[int]bool // logged as without media-only addresses
}

// claim reports whether a client may open the addresses now, and whether they
// failed before; then one client gets them per mediaRetry.
func (f *mediaFailures) claim(dc int) (ok, again bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	retry, failed := f.retry[dc]
	if !failed {
		return true, false
	}
	if time.Now().Before(retry) {
		return false, true
	}
	f.retry[dc] = time.Now().Add(mediaRetry)
	return true, true
}

// add reports whether the failure is new.
func (f *mediaFailures) add(dc int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.retry == nil {
		f.retry = make(map[int]time.Time)
	}
	_, failed := f.retry[dc]
	f.retry[dc] = time.Now().Add(mediaRetry)
	return !failed
}

func (f *mediaFailures) clear(dc int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.retry, dc)
}

// addMissing reports whether this is the first client without the addresses.
func (f *mediaFailures) addMissing(dc int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.missing == nil {
		f.missing = make(map[int]bool)
	}
	first := !f.missing[dc]
	f.missing[dc] = true
	return first
}

// mediaWatch finds out that the media-only addresses of a DC do not work. A
// gotd pool does not tell: it dials again without end while a request waits.
type mediaWatch struct {
	limit time.Duration
	fail  func(err error, unreachable bool)

	mu        sync.Mutex
	timer     *time.Timer // runs from a dial until a connection is ready
	failed    int         // dials in a row
	connected bool        // a dial has succeeded since timer started
	stopped   bool
}

func (w *mediaWatch) dialing() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped || w.timer != nil {
		return
	}
	w.connected = false
	var timer *time.Timer
	timer = time.AfterFunc(w.limit, func() {
		w.mu.Lock()
		current, connected := w.timer == timer, w.connected
		w.mu.Unlock()
		if current {
			w.fail(fmt.Errorf("no connection got ready within %s", w.limit), !connected)
		}
	})
	w.timer = timer
}

func (w *mediaWatch) dialed(ctx context.Context, err error) {
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return // the pool closes
	}
	w.mu.Lock()
	if err == nil {
		w.connected, w.failed = true, 0
	} else {
		w.failed++
	}
	failed := !w.stopped && w.failed >= mediaFailedDials
	w.mu.Unlock()
	if failed {
		w.fail(err, true)
	}
}

func (w *mediaWatch) ready() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failed = 0
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

func (w *mediaWatch) stop() {
	w.ready()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = true
}

// mediaRoutes sends upload.getFile over the media-only addresses of a DC, where
// Telegram does not limit the speed as over the regular ones.
type mediaRoutes struct {
	home     int // DC of the account, zero if unknown
	limit    time.Duration
	pacer    *redialPacer
	failures *mediaFailures
	open     func(ctx context.Context, dc int) (*cancelSafePool, error)
	regular  func(ctx context.Context, dc int) (tg.Invoker, error)
	wrap     func(tg.Invoker) tg.Invoker

	ctx      context.Context
	cancel   context.CancelFunc
	attempts sync.WaitGroup

	mu       sync.Mutex
	routes   map[int]*mediaRoute
	closed   bool
	closeErr error
}

// dc is where the file of a request is, as far as known.
func (m *mediaRoutes) dc(ctx context.Context) int {
	if dc, ok := ctx.Value(documentDCKey{}).(int); ok {
		return dc
	}
	return m.home
}

func (m *mediaRoutes) route(dc int) tg.Invoker {
	m.mu.Lock()
	defer m.mu.Unlock()
	route, ok := m.routes[dc]
	if !ok {
		route = &mediaRoute{mediaRoutes: m, dc: dc}
		route.api = m.wrap(route)
		m.routes[dc] = route
	}
	return route.api
}

// close ends every attempt and waits until its pool is closed.
func (m *mediaRoutes) close() error {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.cancel()
	m.attempts.Wait()
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closeErr
}

type mediaRoute struct {
	*mediaRoutes
	dc  int
	api tg.Invoker // the route with the middleware of the account

	mu      sync.Mutex
	current *mediaAttempt
	retry   time.Time // zero unless the route failed for this client
}

// mediaAttempt is one pool to the media-only addresses, from its opening until
// it failed or the client closes; then ctx is done.
type mediaAttempt struct {
	ctx    context.Context
	end    context.CancelCauseFunc
	again  bool          // after a failure: requests do not wait for it
	opened chan struct{} // closed after pool is set
	pool   *cancelSafePool
}

// Invoke is innermost in the middleware chain, so that a request that changes
// to the regular addresses is still one attempt.
func (r *mediaRoute) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	attempt, err := r.attempt(ctx)
	if err != nil {
		return err
	}
	if attempt != nil {
		pool := countDownloadRoute(attempt.pool, "media_only")
		for resends := 0; ; resends++ {
			err := pool.Invoke(ctx, input, output)
			if _, answered := tgerr.As(err); err == nil || answered || ctx.Err() != nil {
				return err
			}
			if attempt.ctx.Err() != nil {
				break
			}
			if !errors.Is(err, rpc.ErrResultLost) || resends == mediaResends {
				return err
			}
		}
	}
	regular, err := r.regular(ctx, r.dc)
	if err != nil {
		return err
	}
	return countDownloadRoute(regular, "regular").Invoke(ctx, input, output)
}

// attempt returns the open attempt, or nil for the regular addresses.
func (r *mediaRoute) attempt(ctx context.Context) (*mediaAttempt, error) {
	r.mu.Lock()
	attempt := r.current
	if attempt == nil {
		attempt = r.start()
	}
	r.mu.Unlock()
	if attempt == nil {
		return nil, nil
	}
	if attempt.again {
		select {
		case <-attempt.opened:
		default:
			return nil, nil
		}
	}
	select {
	case <-attempt.opened:
	case <-attempt.ctx.Done():
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if cause := context.Cause(attempt.ctx); cause != nil {
		if _, flood := tgerr.AsFloodWait(cause); flood {
			return nil, fmt.Errorf("open Telegram target DC %d: %w", r.dc, cause)
		}
		return nil, nil
	}
	return attempt, nil
}

// start opens the media-only addresses unless they failed lately. It does not
// depend on the request that needs them first. The caller must hold r.mu.
func (r *mediaRoute) start() *mediaAttempt {
	if time.Now().Before(r.retry) {
		return nil
	}
	r.mediaRoutes.mu.Lock()
	defer r.mediaRoutes.mu.Unlock()
	if r.closed {
		return nil
	}
	ok, again := r.failures.claim(r.dc)
	if !ok {
		return nil
	}
	attempt := &mediaAttempt{again: again || !r.retry.IsZero(), opened: make(chan struct{})}
	attempt.ctx, attempt.end = context.WithCancelCause(r.ctx)
	r.current = attempt
	r.attempts.Go(func() { r.run(attempt) })
	return attempt
}

func (r *mediaRoute) run(attempt *mediaAttempt) {
	watch := &mediaWatch{limit: r.limit, fail: func(err error, unreachable bool) { r.fail(attempt, err, unreachable) }}
	defer watch.stop()
	defer r.pacer.watchMedia(r.dc, watch)()
	pool, err := r.open(attempt.ctx, r.dc)
	if err != nil {
		r.fail(attempt, err, false)
		return
	}
	watch.ready()
	pool.onReady = watch.ready
	if attempt.again {
		// The home DC and a DC with a stored key open without a connection.
		err := pool.Invoke(attempt.ctx, &tg.HelpGetConfigRequest{}, &tg.Config{})
		if _, answered := tgerr.As(err); err != nil && !answered {
			r.fail(attempt, err, false)
		} else {
			r.restored(attempt)
		}
	}
	attempt.pool = pool
	close(attempt.opened)
	<-attempt.ctx.Done()
	if err := pool.Close(); err != nil && !errors.Is(err, context.Canceled) {
		r.mediaRoutes.mu.Lock()
		r.closeErr = errors.Join(r.closeErr, err)
		r.mediaRoutes.mu.Unlock()
	}
}

func (r *mediaRoute) restored(attempt *mediaAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current != attempt || attempt.ctx.Err() != nil {
		return
	}
	r.retry = time.Time{}
	r.failures.clear(r.dc)
	slog.Info("telegram.media_only_restored", "dc", r.dc)
}

// fail ends the attempt, and its requests change to the regular addresses. When
// the addresses are unreachable, that holds for every account.
func (r *mediaRoute) fail(attempt *mediaAttempt, err error, unreachable bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current != attempt {
		return
	}
	r.current = nil
	defer attempt.end(err)
	_, flood := tgerr.AsFloodWait(err)
	if flood && !attempt.again || r.ctx.Err() != nil {
		return // the account has to wait, or the client closes
	}
	known := !r.retry.IsZero()
	r.retry = time.Now().Add(mediaRetry)
	switch {
	case errors.Is(err, telegram.ErrNoMediaOnly):
		if r.failures.addMissing(r.dc) {
			slog.Info("telegram.media_only_unavailable", "dc", r.dc, "error", err)
		}
		return
	case unreachable:
		known = !r.failures.add(r.dc)
	}
	if !known {
		slog.Warn("telegram.media_only_failed", "dc", r.dc, "retry_in", mediaRetry, "error", err)
	}
}
