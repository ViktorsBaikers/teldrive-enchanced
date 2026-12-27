package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"

	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
)

const (
	// mediaRetry is how long the media-only addresses of a DC are left alone
	// after they failed, as in gotd.
	mediaRetry = 5 * time.Minute
	// mediaSilenceRetry is that time for one account after its connections fell silent. It
	// doubles up to mediaRetry with each failure, until the connections have worked for mediaRetry.
	mediaSilenceRetry = 10 * time.Second
	// mediaOpenLimit leaves the regular addresses the other half of a read attempt.
	mediaOpenLimit = defaultTelegramReadTimeout / 2
	// mediaPoolLimit is for the opening of a pool with everything that it asks
	// Telegram. An acknowledged request has no limit in gotd, and the authorization
	// transfer keeps the regular addresses waiting.
	mediaPoolLimit = time.Minute
	// mediaFailedDials in a row are a failure; one may be bad luck.
	mediaFailedDials = 2
	// mediaResends is how often one attempt is sent again after its connection
	// ended before the answer. Media servers do that under sustained load.
	mediaResends = 5
	// mediaAnswerLimit is above the usual answer of tens of milliseconds, and also
	// above the first ones of a connection. On a slow link the limit is
	// mediaAnswerFactor times the median of the last mediaAnswerTimes answers.
	mediaAnswerLimit  = time.Second
	mediaAnswerFactor = 3
	mediaAnswerTimes  = 8
	// mediaSuspectLimit replaces mediaAnswerLimit after a request without an answer
	// in time: the next ones may meet the same silent connections.
	mediaSuspectLimit = 300 * time.Millisecond
	// mediaSecondRequests at a time bound the extra load, which on a slow link
	// delays the answers further; with two that did not end at 2 MiB/s. More
	// requests wait for their turn.
	mediaSecondRequests = 1
	// mediaTurnLimit is how long a second request keeps its turn at least; more on
	// a slow link. With 1 s, steady 2 MiB/s did not always get rid of them.
	mediaTurnLimit = 1200 * time.Millisecond
	// mediaSilentRequests in a row without an answer in time end the route.
	mediaSilentRequests = 3
	// mediaSaveLimit of silence ends the route for uploads, see saveSilence. It is long
	// because an upload can fill a slow link: a part that is given up has used it for
	// nothing.
	mediaSaveLimit = 30 * time.Second
)

type documentDCKey struct{}

// withDocumentDC tells the pooled API which DC holds the file of a request.
func withDocumentDC(ctx context.Context, dc int) context.Context {
	if dc <= 0 {
		return ctx
	}
	return context.WithValue(ctx, documentDCKey{}, dc)
}

func countRegularRoute(next tg.Invoker) tg.Invoker {
	return telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		switch input.(type) {
		case *tg.UploadGetFileRequest:
			metrics.AddTelegramDownloadRequest("regular")
			return timeAnswer(ctx, "regular", func() error { return next.Invoke(ctx, input, output) })
		case *tg.UploadSaveBigFilePartRequest, *tg.UploadSaveFilePartRequest:
			metrics.AddTelegramUploadRequest("regular")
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
	fail  func(err error)

	mu      sync.Mutex
	dials   map[*mediaDial]struct{} // without a ready connection yet
	open    int                     // connections that got ready and are not closed
	failed  int                     // dials in a row
	stopped bool
	sent    time.Time // the system has taken bytes to send
}

func (w *mediaWatch) bytesSent() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sent = time.Now()
}

// mediaDial is a dial and its repetitions; they share one limit.
type mediaDial struct {
	timer  *time.Timer
	over   bool // the next dial takes its place
	alive  bool // the server has sent something
	others bool // another connection got ready meanwhile
	late   bool // its limit has passed, but other connections work
	ready  bool // counted in open
}

func (w *mediaWatch) dialing() *mediaDial {
	w.mu.Lock()
	defer w.mu.Unlock()
	for dial := range w.dials {
		if dial.over && dial.late {
			delete(w.dials, dial) // the next dial has a limit of its own
		} else if dial.over {
			dial.over, dial.alive = false, false
			return dial
		}
	}
	dial := &mediaDial{}
	if w.stopped {
		return dial
	}
	dial.timer = time.AfterFunc(w.limit, func() {
		w.mu.Lock()
		_, waiting := w.dials[dial]
		others := w.others(dial)
		if dial.late = others; !others {
			delete(w.dials, dial)
		}
		w.mu.Unlock()
		if waiting && !others {
			w.fail(logging.Reason(fmt.Sprintf("no connection got ready within %s", w.limit)))
		}
	})
	w.dials[dial] = struct{}{}
	return dial
}

// others reports whether the addresses work, although this dial hangs. The
// caller must hold w.mu.
func (w *mediaWatch) others(dial *mediaDial) bool { return dial.others || w.open > 0 }

func (w *mediaWatch) dialed(ctx context.Context, dial *mediaDial, err error) {
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return // the pool closes
	}
	w.mu.Lock()
	if err == nil {
		w.failed = 0
	} else {
		dial.over = true
		if hung := ctx.Err() != nil; !hung || !w.others(dial) {
			w.failed++
		}
	}
	failed := !w.stopped && w.failed >= mediaFailedDials
	w.mu.Unlock()
	if failed {
		w.fail(err)
	}
}

// ready ends the dials except those that hang: the time of the next one must not
// start before its own dial.
func (w *mediaWatch) ready() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failed = 0
	for dial := range w.dials {
		if dial.over || dial.alive {
			if !dial.over {
				dial.ready = true
				w.open++
			}
			dial.timer.Stop()
			delete(w.dials, dial)
		} else {
			dial.others = true
		}
	}
}

func (w *mediaWatch) stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = true
	for dial := range w.dials {
		dial.timer.Stop()
	}
	clear(w.dials)
}

// watchedConn tells the watch what becomes of a dial that succeeded.
type watchedConn struct {
	transport.Conn
	watch *mediaWatch
	dial  *mediaDial
}

func (c *watchedConn) Recv(ctx context.Context, b *bin.Buffer) error {
	err := c.Conn.Recv(ctx, b)
	if err == nil {
		c.watch.mu.Lock()
		c.dial.alive = true
		c.watch.mu.Unlock()
	}
	return err
}

func (c *watchedConn) Close() error {
	c.watch.mu.Lock()
	c.dial.over = true
	if c.dial.ready {
		c.dial.ready = false
		c.watch.open--
	}
	c.watch.mu.Unlock()
	return c.Conn.Close()
}

// mediaRoutes sends upload.getFile, or upload.saveBigFilePart and saveFilePart, over the
// media-only addresses of a DC, where Telegram does not limit the speed as over the
// regular ones. A client may read after its uploads, but not upload
// again: watchMedia has room for one of them, and the first read closes the upload pool.
type mediaRoutes struct {
	method   string // for the log
	count    func(route string)
	account  int64 // for the log
	home     int   // DC of the account, zero if unknown
	limit    time.Duration
	pacer    *redialPacer
	failures *mediaFailures
	open     func(ctx context.Context, dc int) (*cancelSafePool, error)
	regular  func(ctx context.Context, dc int) (tg.Invoker, error)
	wrap     func(tg.Invoker) tg.Invoker
	flooded  func() bool // the account must wait before the method
	// floodLeft is how long the account must still wait before upload.getFile.
	floodLeft func() time.Duration
	spend     func() // counts a request that the account sends besides the one of the caller
	// noteFlood makes the account wait after a flood of the media-only addresses.
	noteFlood func(ctx context.Context, input bin.Encoder, err error) error

	ctx      context.Context
	cancel   context.CancelFunc
	attempts sync.WaitGroup
	requests sync.WaitGroup // of races

	mu       sync.Mutex
	routes   map[int]*mediaRoute
	noSecond time.Time // no second requests until then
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
		route = &mediaRoute{mediaRoutes: m, dc: dc, seconds: make(chan struct{}, mediaSecondRequests)}
		route.api = m.wrap(route)
		m.routes[dc] = route
	}
	return route.api
}

// endedRequest is never sent: a pool only opens a connection for it.
type endedRequest struct{}

func (endedRequest) Encode(*bin.Buffer) error { return errRequestEnded }

// openAhead opens connections to the home DC before it is known which file is read: not more
// than one stream uses by default, as the clients of many bots can start at once.
func (m *mediaRoutes) openAhead(connections int) {
	m.route(m.home)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	route := m.routes[m.home]
	m.requests.Go(func() {
		attempt, _ := route.attempt(nil)
		if attempt == nil {
			return
		}
		select {
		case <-attempt.opened:
		case <-attempt.ctx.Done():
			return
		}
		var opening sync.WaitGroup
		for range min(connections, defaultTelegramReadParallel) {
			opening.Go(func() { _ = attempt.pool.Invoke(attempt.ctx, endedRequest{}, nil) })
		}
		opening.Wait()
	})
}

// close ends every attempt and waits until its pool is closed. The regular
// pools must be closed before the wait for requests.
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

	seconds chan struct{} // holds the second requests until their answer is late

	mu      sync.Mutex
	current *mediaAttempt
	retry   time.Time     // zero unless the route failed for this client
	wait    time.Duration // the last one after silence
}

// mediaAttempt is one pool to the media-only addresses, from its opening until
// it failed or the client closes; then ctx is done.
type mediaAttempt struct {
	ctx    context.Context
	end    context.CancelCauseFunc
	again  bool          // after a failure: requests do not wait for it
	opened chan struct{} // closed after pool is set
	pool   *cancelSafePool
	watch  *mediaWatch
	ready  atomic.Bool // a connection has got ready

	restored   time.Time // zero unless again
	answers    int       // of Telegram; guarded by the mutex of the route, like the rest
	silent     int       // requests in a row without an answer in time
	answeredAt time.Time
	times      []time.Duration // of the last answers to chunks, including the wait for a connection

	suspected time.Time // of the last request without an answer in time, until a later one got it
}

// openError is an answer of Telegram to the opening of a pool. It hides the
// answer from the middleware, which would take it for that of the file read.
type openError struct{ err error }

func (e *openError) Error() string { return "open Telegram pool" }

func hideOpenAnswer(err error) error {
	if _, answered := tgerr.As(err); answered {
		return &openError{err: err}
	}
	return err
}

func (m *mediaRoutes) invoke(ctx context.Context, dc int, input bin.Encoder, output bin.Decoder) error {
	err := m.route(dc).Invoke(ctx, input, output)
	if open, ok := errors.AsType[*openError](err); ok {
		return open.err
	}
	return err
}

// Invoke is innermost in the middleware chain, so that a request that changes
// to the regular addresses is still one attempt.
func (r *mediaRoute) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	read, _ := input.(*tg.UploadGetFileRequest)
	attempt, seen := r.attempt(read)
	if attempt == nil {
		return r.invokeRegular(ctx, input, output)
	}
	var err error
	if _, file := output.(*tg.UploadFileBox); file {
		err = r.race(ctx, attempt, seen, input, output)
	} else {
		err = r.save(ctx, attempt, input, output)
	}
	if err != nil && r.ctx.Err() != nil && ctx.Err() == nil {
		return errMigratingPoolClosed
	}
	return err
}

// save sends a file part over the media-only addresses, and over the regular ones
// when it gets no answer there. Unlike race it never has two copies on the way: on
// a slow link they would delay the other parts. The part may still arrive twice,
// which is harmless, as Telegram stores it under its number.
func (r *mediaRoute) save(ctx context.Context, attempt *mediaAttempt, input bin.Encoder, output bin.Decoder) error {
	mediaCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(attempt.ctx, cancel)() // also ends a write that blocks
	started, seen := time.Now(), r.answers(attempt)
	go r.watchSave(mediaCtx, attempt)
	err := r.invokeMedia(mediaCtx, attempt, input, output)
	if _, failed := tgerr.As(err); err == nil || failed {
		r.answered(attempt, started)
		return err
	}
	if ctx.Err() != nil {
		return err
	}
	if r.answers(attempt) == seen {
		r.fail(attempt, err, true)
	}
	if r.flooded() {
		return fmt.Errorf("%w: %w", rpc.ErrResultLost, err) // to be sent again after the wait
	}
	return r.invokeRegular(ctx, input, output)
}

// watchSave ends the route when it is silent: no part got an answer, and the system
// took no bytes to send. As long as others get answers, a late part waits in the queue
// of a slow link.
func (r *mediaRoute) watchSave(ctx context.Context, attempt *mediaAttempt) {
	started := time.Now()
	for {
		silence, limit := r.saveSilence(attempt, started)
		if silence >= limit {
			r.fail(attempt, fmt.Errorf("no answer within %s", limit), true)
			return
		}
		timer := time.NewTimer(limit - silence)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// saveSilence returns how long the route has been silent for a part that started then,
// and how long it may be. The last bytes wait in the buffers of the system, which can
// hold a whole part. The slower the link took the bytes before, the longer that lasts.
func (r *mediaRoute) saveSilence(attempt *mediaAttempt, started time.Time) (silence, limit time.Duration) {
	r.mu.Lock()
	begin := laterTime(started, attempt.answeredAt)
	r.mu.Unlock()
	attempt.watch.mu.Lock()
	last := laterTime(begin, attempt.watch.sent)
	attempt.watch.mu.Unlock()
	return time.Since(last), max(mediaSaveLimit, mediaAnswerFactor*last.Sub(begin))
}

func laterTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func (r *mediaRoute) answers(attempt *mediaAttempt) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return attempt.answers
}

type mediaAnswer struct {
	box      tg.UploadFileBox
	err      error
	panicked any
}

// race sends the request over the media-only addresses, and once more over the
// regular ones when there is no answer within answerLimit. It does not wait
// for the request that lost: gotd ends one on a silent connection only after 15 s.
func (r *mediaRoute) race(ctx context.Context, attempt *mediaAttempt, seen int, input bin.Encoder, output bin.Decoder) error {
	var request bin.Buffer // Encode of a request writes to it, so that two must not share it
	if err := input.Encode(&request); err != nil {
		return err
	}
	raceCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.ctx, cancel)()
	media := r.send(raceCtx, func(box *tg.UploadFileBox) error {
		err := r.invokeMedia(raceCtx, attempt, encodedRequest(request.Buf), box)
		return r.noteFlood(ctx, input, err) // the caller does not see it when the second request wins
	})
	chunk := input.(*tg.UploadGetFileRequest).Limit == telegramReadChunk
	started, latest := time.Now(), mediaOpenLimit
	if deadline, ok := ctx.Deadline(); ok {
		latest = min(latest, time.Until(deadline)/2)
	}
	shortest := r.shortestLimit(attempt)
	timer := time.NewTimer(r.answerLimit(attempt, shortest, latest))
	defer timer.Stop()
	var turn chan<- struct{} // set while the second request waits for its turn
	var second <-chan *mediaAnswer
	var mediaErr error
	answered, late := false, false
	lost := func() {
		if late && !answered && !errors.Is(ctx.Err(), context.Canceled) {
			r.unanswered(attempt, seen)
		}
	}
	for {
		select {
		case answer := <-media:
			media, mediaErr = nil, answer.result()
			_, failed := tgerr.As(mediaErr)
			_, flood := tgerr.AsFloodWait(mediaErr)
			if answered = mediaErr == nil || failed; answered {
				r.answered(attempt, started)
			}
			switch {
			case mediaErr == nil:
				if chunk {
					r.addAnswerTime(attempt, time.Since(started))
				}
				*output.(*tg.UploadFileBox) = answer.box
				return nil
			case second != nil && (flood || !answered):
				// The second request may still get the chunk.
			case errors.Is(mediaErr, errMediaRouteEnded):
				return r.invokeRegular(ctx, input, output)
			case turn != nil && !answered && ctx.Err() == nil:
				lost()
				return r.invokeRegular(ctx, input, output) // now it is the only request
			default:
				lost()
				return mediaErr
			}
		case answer := <-second:
			second = nil
			err := answer.result()
			if err == nil {
				r.suspect(attempt) // an answer to an earlier request must not have ended it
				lost()
				*output.(*tg.UploadFileBox) = answer.box
				return nil
			}
			r.noteSecond(err)
			switch {
			case media != nil:
				// The first request goes on.
			case errors.Is(mediaErr, errMediaRouteEnded):
				return err
			default:
				lost()
				return mediaErr
			}
		case <-timer.C:
			if left := r.answerLimit(attempt, shortest, latest) - time.Since(started); left > 0 {
				timer.Reset(left) // the answers to others show that the link is slow
				continue
			}
			late = true
			r.suspect(attempt)
			turn = r.seconds
		case turn <- struct{}{}:
			turn = nil
			if !r.maySendSecond() {
				<-r.seconds
				continue
			}
			// On a silent connection it can last a minute, even after the race.
			giveBack := time.AfterFunc(r.answerLimit(attempt, mediaTurnLimit, latest), func() { <-r.seconds })
			second = r.send(raceCtx, func(box *tg.UploadFileBox) error {
				defer func() {
					if giveBack.Stop() {
						<-r.seconds
					}
				}()
				r.spend()
				return r.invokeRegular(raceCtx, encodedRequest(request.Buf), box)
			})
		case <-ctx.Done():
			lost()
			return ctx.Err()
		}
	}
}

type encodedRequest []byte

func (r encodedRequest) Encode(b *bin.Buffer) error {
	b.Put(r)
	return nil
}

// send runs one request of a race. Its answer has a value of its own, as the
// other request may have won when it arrives.
func (m *mediaRoutes) send(ctx context.Context, invoke func(*tg.UploadFileBox) error) <-chan *mediaAnswer {
	done := make(chan *mediaAnswer, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		done <- &mediaAnswer{err: errMigratingPoolClosed}
		return done
	}
	m.requests.Go(func() {
		answer := &mediaAnswer{}
		defer func() {
			if answer.panicked = recover(); answer.panicked != nil && ctx.Err() != nil {
				slog.ErrorContext(ctx, "telegram.pool_panic", "panic", answer.panicked) // the caller may be gone
			}
			done <- answer
		}()
		answer.err = invoke(&answer.box)
	})
	return done
}

// result raises a panic again on the goroutine of the caller.
func (a *mediaAnswer) result() error {
	if a.panicked != nil {
		panic(a.panicked)
	}
	return a.err
}

// maySendSecond is false while Telegram makes the account wait.
func (m *mediaRoutes) maySendSecond() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return !time.Now().Before(m.noSecond) && !m.flooded()
}

func (m *mediaRoutes) noteSecond(err error) {
	if open, ok := errors.AsType[*openError](err); ok {
		err = open.err
	}
	if wait, flood := tgerr.AsFloodWait(err); flood {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.noSecond = time.Now().Add(wait)
	}
}

var errMediaRouteEnded = error(logging.Reason("media-only route ended"))

func (r *mediaRoute) invokeMedia(ctx context.Context, attempt *mediaAttempt, input bin.Encoder, output bin.Decoder) error {
	select {
	case <-attempt.opened:
	case <-attempt.ctx.Done():
	case <-ctx.Done():
		return ctx.Err()
	}
	if cause := context.Cause(attempt.ctx); cause != nil {
		if _, flood := tgerr.AsFloodWait(cause); flood {
			return hideOpenAnswer(fmt.Errorf("open Telegram target DC %d: %w", r.dc, cause))
		}
		return errMediaRouteEnded
	}
	for resends := 0; ; resends++ {
		if resends > 0 {
			r.spend()
		}
		r.count("media_only")
		err := timeAnswer(ctx, "media_only", func() error { return attempt.pool.Invoke(ctx, input, output) })
		if _, answered := tgerr.As(err); err == nil || answered || ctx.Err() != nil {
			return err
		}
		if attempt.ctx.Err() != nil {
			return errMediaRouteEnded
		}
		if !errors.Is(err, rpc.ErrResultLost) || resends == mediaResends || r.flooded() {
			return err
		}
	}
}

func (r *mediaRoute) invokeRegular(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if r.ctx.Err() != nil {
		return errMigratingPoolClosed // the regular pools close next
	}
	regular, err := r.regular(ctx, r.dc)
	if err != nil {
		return hideOpenAnswer(err)
	}
	r.count("regular")
	return timeAnswer(ctx, "regular", func() error { return regular.Invoke(ctx, input, output) })
}

// attempt returns the attempt to use, with the number of its answers so far,
// or nil for the regular addresses. Before the first connection is ready the
// number is -1. A try after a failure asks for the start of read, if there is one.
func (r *mediaRoute) attempt(read *tg.UploadGetFileRequest) (*mediaAttempt, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	attempt := r.current
	if attempt == nil {
		attempt = r.start(read)
	}
	if attempt == nil {
		return nil, 0
	}
	if attempt.again {
		select {
		case <-attempt.opened:
		default:
			return nil, 0
		}
	}
	if !attempt.ready.Load() {
		return attempt, -1
	}
	return attempt, attempt.answers
}

func (r *mediaRoute) answered(attempt *mediaAttempt, started time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	attempt.answers++
	attempt.answeredAt = time.Now()
	attempt.silent = 0
	if started.After(attempt.suspected) {
		attempt.suspected = time.Time{}
	}
}

// suspect marks the route until a later request gets an answer.
func (r *mediaRoute) suspect(attempt *mediaAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	attempt.suspected = time.Now()
}

func (r *mediaRoute) addAnswerTime(attempt *mediaAttempt, took time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(attempt.times) == mediaAnswerTimes {
		attempt.times = slices.Delete(attempt.times, 0, 1)
	}
	attempt.times = append(attempt.times, took)
}

// shortestLimit is the limit of a request that starts now when answers are quick.
// Without any answer it is not known whether they are.
func (r *mediaRoute) shortestLimit(attempt *mediaAttempt) time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if attempt.suspected.IsZero() || len(attempt.times) == 0 {
		return mediaAnswerLimit
	}
	return mediaSuspectLimit
}

// answerLimit is how long a request may wait for its answer before it is sent
// again. The median keeps a few late answers from raising it.
func (r *mediaRoute) answerLimit(attempt *mediaAttempt, shortest, latest time.Duration) time.Duration {
	r.mu.Lock()
	times := slices.Sorted(slices.Values(attempt.times))
	r.mu.Unlock()
	if len(times) == 0 {
		return shortest
	}
	return max(shortest, min(mediaAnswerFactor*times[(len(times)-1)/2], latest))
}

// unanswered counts a request that got no answer in time, unless others got one
// since it started: then it may have waited for a busy connection. One from
// before the first ready connection does not count: until then the watch decides,
// and for every account.
func (r *mediaRoute) unanswered(attempt *mediaAttempt, seen int) {
	r.mu.Lock()
	if attempt.answers != seen {
		r.mu.Unlock()
		return
	}
	attempt.silent++
	failed := attempt.silent >= mediaSilentRequests
	r.mu.Unlock()
	if failed {
		r.fail(attempt, logging.Reason(fmt.Sprintf("%d requests in a row without an answer", mediaSilentRequests)), false)
	}
}

// start opens the media-only addresses unless they failed lately. It does not
// depend on the request that needs them first. The caller must hold r.mu.
func (r *mediaRoute) start(read *tg.UploadGetFileRequest) *mediaAttempt {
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
	attempt.watch = &mediaWatch{
		limit: r.limit, dials: make(map[*mediaDial]struct{}),
		fail: func(err error) { r.fail(attempt, err, true) },
	}
	r.current = attempt
	var probe bin.Encoder = &tg.HelpGetConfigRequest{}
	if read != nil {
		// A server can answer other requests, but no file reads. The caller's own request is written to when it is sent.
		small := *read
		small.Limit = telegramReadAlign
		probe = &small
	}
	r.attempts.Go(func() { r.run(attempt, probe) })
	return attempt
}

func (r *mediaRoute) run(attempt *mediaAttempt, probe bin.Encoder) {
	defer attempt.watch.stop()
	defer r.pacer.watchMedia(r.dc, attempt.watch)()
	opening, opened := context.WithTimeout(attempt.ctx, mediaPoolLimit)
	defer opened()
	pool, err := r.open(opening, r.dc)
	if err != nil {
		r.fail(attempt, err, false)
		return
	}
	attempt.watch.ready()
	pool.onReady = func() {
		attempt.ready.Store(true)
		attempt.watch.ready()
	}
	if attempt.again {
		// The home DC and a DC with a stored key open without a connection.
		err := r.probe(attempt.ctx, pool, probe)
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

// probe sends request as soon as the account may.
func (r *mediaRoute) probe(ctx context.Context, pool *cancelSafePool, request bin.Encoder) error {
	var answer bin.Decoder = &tg.Config{}
	limited, cancel := context.WithCancel(ctx)
	defer cancel()
	limit := time.AfterFunc(mediaPoolLimit, cancel) // without the time of a flood wait
	defer limit.Stop()
	_, read := request.(*tg.UploadGetFileRequest)
	if read {
		answer = &tg.UploadFileBox{}
		for {
			_ = pool.Invoke(limited, endedRequest{}, nil) // a flood wait can begin while the connection opens
			left := r.floodLeft()
			if left <= 0 {
				break
			}
			limit.Stop()
			select {
			case <-time.After(left):
			case <-ctx.Done():
				return ctx.Err()
			}
			limit.Reset(mediaPoolLimit)
		}
		r.spend()
		r.count("media_only")
	}
	// A request on a silent connection outlives its context, until the pool closes.
	answered := make(chan error, 1)
	go func() { answered <- pool.Invoke(limited, request, answer) }()
	select {
	case err := <-answered:
		if read {
			err = r.noteFlood(ctx, request, err)
		}
		return err
	case <-limited.Done():
		return limited.Err()
	}
}

func (r *mediaRoute) restored(attempt *mediaAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current != attempt || attempt.ctx.Err() != nil {
		return
	}
	r.retry, attempt.restored = time.Time{}, time.Now()
	r.failures.clear(r.dc)
	slog.Info("telegram.media_only_restored", "method", r.method, "dc", r.dc, "account_id", r.account)
}

// fail ends the attempt, and its requests change to the regular addresses. A
// shared failure holds for every account of the factory.
func (r *mediaRoute) fail(attempt *mediaAttempt, err error, shared bool) {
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
	known, wait := !r.retry.IsZero(), mediaRetry
	shared = shared && !known // a failed retry of one account says nothing about the others
	if !shared && (attempt.silent >= mediaSilentRequests || r.wait > 0) {
		if r.wait = min(2*r.wait, mediaRetry); r.wait == 0 || attempt.answeredAt.Sub(attempt.restored) >= mediaRetry {
			r.wait = mediaSilenceRetry
		}
		// Many accounts fall silent together: up to a quarter less keeps their tries apart.
		wait = r.wait - r.wait*time.Duration(r.account%25)/100
	}
	r.retry = time.Now().Add(wait)
	switch {
	case errors.Is(err, telegram.ErrNoMediaOnly):
		if r.failures.addMissing(r.dc) {
			slog.Info("telegram.media_only_unavailable", "method", r.method, "dc", r.dc, "error", err)
		}
		return
	case shared:
		known = !r.failures.add(r.dc)
	}
	if !known {
		slog.LogAttrs(r.ctx, slog.LevelWarn, "telegram.media_only_failed", append([]slog.Attr{
			slog.String("method", r.method), slog.Int("dc", r.dc), slog.Int64("account_id", r.account), slog.Duration("retry_in", wait),
			slog.String("consequence", "these requests use the regular connections until a retry gets an answer"),
		}, logging.ErrorAttrs(err)...)...)
	}
}
