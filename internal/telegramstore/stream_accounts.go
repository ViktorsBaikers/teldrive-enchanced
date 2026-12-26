package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
)

const (
	// widenRetryDelay is the pause after a search that found no further account.
	widenRetryDelay = time.Second
	// searchTimeout ends a search whose account does not become ready.
	searchTimeout = 10 * time.Second
	// startTimeout is how long a download waits for its first account before it tries another.
	// It is longer than the default dial-timeout, so that a failed connection is seen as one.
	startTimeout = 15 * time.Second
	// slowStartTimeout ends a download for which no account gets ready.
	slowStartTimeout = time.Minute
	// furtherTimeout is how long one chunk may take on a further account,
	// document lookup included, while the stream has another account.
	furtherTimeout = 5 * time.Second
	// maxSearchAccounts is how many accounts may fail before the work of one request fails.
	maxSearchAccounts = 4
	// idleRelease is how long a further account may serve nothing before a stream that waits for
	// no chunk gives it back. A paused film would otherwise keep its bots from other films and from uploads.
	idleRelease = 10 * time.Second
)

// streamAccounts are the Telegram accounts of one download session. It starts
// with the session's own account. While all of them wait out an upload.getFile
// flood, one further account at a time is leased, up to max.
type streamAccounts struct {
	ctx    context.Context // ends with the session
	cancel context.CancelFunc
	max    int
	lease  func(ctx context.Context, used []int64) (*gotdDownloadSession, error)
	owner  func(ctx context.Context) (*gotdDownloadSession, error) // the user's own account
	// answered is called when Telegram answered an account of the stream, so the network works.
	answered func()

	mu      sync.Mutex
	live    []*streamAccount // never empty: the last one is not dropped
	used    []int64          // every account that joined, also dropped ones
	opening context.Context  // done when the running search ends; nil without one
	retryAt time.Time
	closed  bool
	widened bool
}

type streamAccount struct {
	session *gotdDownloadSession
	slot    *floodGateSlot
	active  int
	idle    *time.Timer // gives a further account back; nil while it is active
	trusted bool        // the first account, or one that has served a chunk
}

func newStreamAccounts(ctx context.Context, first *gotdDownloadSession, limit int, lease func(context.Context, []int64) (*gotdDownloadSession, error)) *streamAccounts {
	ctx, cancel := context.WithCancel(ctx)
	a := &streamAccounts{ctx: ctx, cancel: cancel, max: limit, lease: lease, answered: func() {}}
	a.join(first)
	return a
}

func (a *streamAccounts) join(session *gotdDownloadSession) {
	account := &streamAccount{session: session, slot: session.slot, trusted: len(a.used) == 0}
	if account.slot == nil {
		account.slot = &floodGateSlot{failFast: true}
	}
	a.live = append(a.live, account)
	a.used = append(a.used, session.accountID)
	if !account.trusted { // the first one belongs to the session
		a.rest(account)
	}
}

// rest gives a further account back when it, and then the stream, serves nothing for idleRelease.
// The caller holds the lock.
func (a *streamAccounts) rest(account *streamAccount) {
	if account.session.accounts == a {
		return
	}
	account.idle = time.AfterFunc(idleRelease, func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		index := slices.Index(a.live, account)
		if a.closed || account.active > 0 || index < 0 || len(a.live) == 1 {
			return
		}
		if slices.ContainsFunc(a.live, func(other *streamAccount) bool { return other.active > 0 }) {
			a.rest(account) // it may have to take over a chunk
			return
		}
		a.live = slices.Delete(a.live, index, index+1)
		a.used = slices.DeleteFunc(a.used, func(id int64) bool { return id == account.session.accountID })
		a.leave(account)
	})
}

// close releases the further accounts. The first one belongs to the session.
func (a *streamAccounts) close() {
	a.cancel()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	for _, account := range a.live {
		a.leave(account)
	}
}

// leave gives back a further account; Close of a pooled session does not block.
func (a *streamAccounts) leave(account *streamAccount) {
	if account.idle != nil {
		account.idle.Stop()
	}
	if account.session.accounts != a {
		_ = account.session.Close()
	}
}

func (a *streamAccounts) first() (account *streamAccount, shared bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.live[0], len(a.live) > 1
}

// others reports whether the stream has another account than this one, which may be dropped already.
func (a *streamAccounts) others(account *streamAccount) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.live) > 1 || a.live[0] != account
}

func (a *streamAccounts) startsWith(session *gotdDownloadSession) bool {
	account, _ := a.first()
	return account.session == session
}

// drop takes a failed account out of the stream. For the last one it looks for
// another first, up to max accounts per stream and searchLimit. It reports false when there is
// none: then the failure is that of the stream.
func (a *streamAccounts) drop(ctx context.Context, account *streamAccount, cause error) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.live) == 1 && a.live[0] == account && !aboutDocument(cause) {
		if _, answer := tgerr.As(cause); answer {
			a.answered()
		}
		further := len(a.used) < min(a.max, searchLimit(cause))
		// The user's own account is in the channel, also when none of the bots is.
		owner := a.owner != nil && channelMissing(cause) && !slices.Contains(a.used, account.session.userID)
		if further || owner {
			a.widen(further, owner)
		}
		if opening := a.opening; opening != nil {
			a.mu.Unlock()
			waitEither(ctx, opening)
			a.mu.Lock()
		}
	}
	index := slices.Index(a.live, account)
	if index < 0 {
		return true
	}
	if len(a.live) == 1 {
		return false
	}
	a.live = slices.Delete(a.live, index, index+1)
	a.leave(account)
	kind := "bot_id"
	if account.session.accountID == account.session.userID {
		kind = "account_id"
	}
	slog.LogAttrs(a.ctx, slog.LevelWarn, "telegram.download_stream_account_dropped", append([]slog.Attr{
		slog.Int64(kind, account.session.accountID), slog.Int("accounts_left", len(a.live)),
	}, append(triesOf(ctx).attrs(), logging.ErrorAttrs(cause)...)...)...)
	return true
}

// searchLimit is how many accounts a stream may have used before it stops to look for one after
// cause. A second account without an answer shows that Telegram or the network is at fault.
func searchLimit(cause error) int {
	failure, answered := tgerr.As(cause)
	if errors.Is(cause, context.DeadlineExceeded) || answered && (failure.Code >= 500 || failure.Code <= -500) {
		return 2
	}
	return maxSearchAccounts
}

// aboutDocument reports a failure that every account would answer with.
func aboutDocument(err error) bool {
	return errors.Is(err, ErrMessageNotFound) || errors.Is(err, ErrDocumentNotFound) ||
		errors.Is(err, ErrSizeMismatch) || errors.Is(err, errDocumentReplaced)
}

func (a *streamAccounts) done(account *streamAccount, served bool) {
	if served {
		a.answered()
	}
	a.mu.Lock()
	if account.active--; account.active == 0 && !a.closed && slices.Contains(a.live, account) {
		a.rest(account)
	}
	account.trusted = account.trusted || served
	report := served && !a.widened && account.session.accounts != a
	a.widened = a.widened || report
	a.mu.Unlock()
	if report {
		metrics.AddTelegramDownloadStreamWidened()
		slog.DebugContext(a.ctx, "telegram.download_stream_widened", "limit", a.max)
	}
}

// acquire returns the least busy account that may send upload.getFile now. When
// all of them must wait it looks for a further one, and waits for that search or
// for the first flood wait to pass, whichever ends first. floods counts the
// flood waits this chunk was answered with; last is the latest of them.
// A late chunk has already timed out on an account: it does not try an untested
// one when a trusted one is free within furtherTimeout, so delays do not add up.
// shared reports that the stream has another account to turn to, taken that the request
// is counted already in the rate of the account.
func (a *streamAccounts) acquire(ctx context.Context, floods map[*streamAccount]int, last error, late bool, taken *atomic.Bool) (account *streamAccount, shared bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		a.mu.Lock()
		trustedOnly := late && slices.ContainsFunc(a.live, func(account *streamAccount) bool {
			return account.trusted && !exhausted(account, floods) && account.slot.remaining() <= furtherTimeout
		})
		var free, soonest *streamAccount
		var shortest time.Duration
		for _, account := range a.live {
			if exhausted(account, floods) || trustedOnly && !account.trusted {
				continue
			}
			wait := account.slot.remaining()
			switch {
			case wait <= 0:
				if free == nil || account.active < free.active {
					free = account
				}
			case soonest == nil || wait < shortest:
				soonest, shortest = account, wait
			}
		}
		if free != nil {
			ok, counted := free.slot.take()
			if !ok { // another stream was faster
				a.mu.Unlock()
				continue
			}
			taken.Store(counted)
			if free.active++; free.idle != nil {
				free.idle.Stop()
			}
			shared = len(a.live) > 1
			a.mu.Unlock()
			return free, shared, nil
		}
		if !trustedOnly {
			a.widen(true, false)
		}
		opening, retryIn := a.opening, time.Until(a.retryAt)
		canWiden := !trustedOnly && !a.closed && len(a.live) < a.max
		a.mu.Unlock()

		if soonest == nil {
			if opening == nil {
				return nil, false, last
			}
			waitEither(ctx, opening)
			continue
		}
		waitCtx, wake := context.WithCancel(ctx)
		stop := func() bool { return true }
		if opening != nil {
			stop = context.AfterFunc(opening, wake)
		} else if canWiden {
			stop = time.AfterFunc(retryIn, wake).Stop
		}
		err := soonest.slot.Wait(waitCtx, tg.UploadGetFileRequestTypeID)
		woken := waitCtx.Err() != nil
		stop()
		wake()
		if err == nil || woken {
			continue
		}
		if trustedOnly {
			late = false // the trusted ones wait longer than allowed: any account will do
			continue
		}
		if opening == nil {
			return nil, false, deadlineWithCause(err, last)
		}
		// The wait is too long to be served, but a further account may still come.
		waitEither(ctx, opening)
	}
}

// exhausted reports that the chunk used up its flood retries on the account.
func exhausted(account *streamAccount, floods map[*streamAccount]int) bool {
	limit := int(account.slot.maxRetries.Load())
	return limit > 0 && floods[account] > limit
}

func waitEither(a, b context.Context) {
	select {
	case <-a.Done():
	case <-b.Done():
	}
}

// widen starts the search for a further account unless one runs, the limit is
// reached, or the last search was just now. With owner, the user's own account
// follows when no further one is found. The caller holds the lock.
func (a *streamAccounts) widen(further, owner bool) {
	if a.closed || a.opening != nil || len(a.live) >= a.max || time.Now().Before(a.retryAt) {
		return
	}
	opening, opened := context.WithCancel(context.Background())
	a.opening = opening
	used := slices.Clone(a.used)
	go func() {
		defer opened()
		ctx, cancel := context.WithTimeout(a.ctx, searchTimeout)
		defer cancel()
		var session *gotdDownloadSession
		err := ErrNoFurtherAccount
		if further {
			session, err = a.lease(ctx, used)
		}
		if owner && err != nil && ctx.Err() == nil {
			session, err = a.owner(ctx)
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		a.opening = nil
		switch {
		case err != nil:
			a.retryAt = time.Now().Add(widenRetryDelay)
			// The leaser does not know that this account hangs and would choose it again.
			if stuck, ok := errors.AsType[*accountStuckError](err); ok {
				a.used = append(a.used, stuck.accountID)
			}
		case a.closed || ctx.Err() != nil: // too late
			a.retryAt = time.Now().Add(widenRetryDelay)
			a.used = append(a.used, session.accountID)
			_ = session.Close()
		default:
			a.join(session)
		}
	}()
}

// accountRange reads one range of a document through the accounts of a session.
// Each account resolves the document itself: access hashes and file references
// are valid only for the account that got them.
type accountRange struct {
	accounts *streamAccounts
	reader   *telegramRangeReader
	request  RangeRequest
	size     int64
	document int64 // the ID, the same for all accounts

	mu      sync.Mutex
	sources map[*streamAccount]*accountSource
}

type accountSource struct {
	ready    chan struct{} // closed when the other fields are set
	source   *rangeSource
	document cachedDocumentLocation
	err      error
	limited  bool // looked up while the stream had another account
}

func (a *streamAccounts) fillRange(ctx context.Context, request RangeRequest, reader *telegramRangeReader) error {
	r := &accountRange{accounts: a, reader: reader, request: request, sources: make(map[*streamAccount]*accountSource)}
	var last *streamAccount // no other account is left
	for {
		account, shared := a.first()
		located := r.locateFor(ctx, account, shared || account != last)
		if located.err == nil {
			r.size, r.document = located.document.Size, located.document.Location.ID
			return fillRangeWithLocation(ctx, request, reader, located.document, r.fetch)
		}
		if ctx.Err() != nil {
			return located.err
		}
		if !a.drop(ctx, account, located.err) {
			if !located.limited || !r.forget(account, located.err) {
				return located.err
			}
			last = account
		}
	}
}

// locate resolves the document on the account, once for all chunks of the range.
func (r *accountRange) locate(ctx context.Context, account *streamAccount, limited bool) *accountSource {
	r.mu.Lock()
	located := r.sources[account]
	if located != nil {
		r.mu.Unlock()
		select {
		case <-located.ready:
			return located
		case <-ctx.Done():
			return &accountSource{err: ctx.Err()}
		}
	}
	located = &accountSource{ready: make(chan struct{}), limited: limited}
	r.sources[account] = located
	r.mu.Unlock()
	defer close(located.ready)
	if limited {
		ctx = context.WithValue(ctx, impatientLookupKey{}, true)
	}
	session := account.session
	api, err := session.client()
	if err != nil {
		located.err = err
		return located
	}
	located.document, located.err = session.documentLocation(ctx, api, r.request.ChannelID, r.request.MessageID, r.request.Siblings)
	located.source = session.rangeSource(api, r.request, located.document)
	located.source.slot = account.slot
	return located
}

// limit bounds the work of one chunk on a further account while the stream has
// another one to go on with.
func (r *accountRange) limit(ctx context.Context, account *streamAccount, shared bool) (context.Context, context.CancelFunc) {
	if !shared || account.session.accounts == r.accounts {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, furtherTimeout)
}

// locateFor gives an account a short time while the stream may still find another one. The
// request goes on, and the next lookup of the account waits for its answer.
func (r *accountRange) locateFor(ctx context.Context, account *streamAccount, limited bool) *accountSource {
	if limited {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, furtherTimeout)
		defer cancel()
	}
	return r.locate(ctx, account, limited)
}

// forget lets the last account try again without the short limits it had while
// there was another one. It reports false when err was neither a timeout nor a flood wait.
func (r *accountRange) forget(account *streamAccount, err error) bool {
	if _, flooded := tgerr.AsFloodWait(err); !flooded && !errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if located := r.sources[account]; located != nil {
		select {
		case <-located.ready:
			if located.err != nil {
				delete(r.sources, account)
			}
		default:
		}
	}
	return true
}

func (r *accountRange) fetch(ctx context.Context, plan telegramReadPlan) ([]byte, error) {
	floods := make(map[*streamAccount]int)
	var failed []*streamAccount
	var last error
	late := false
	for {
		var taken atomic.Bool
		account, shared, err := r.accounts.acquire(ctx, floods, last, late, &taken)
		if err != nil {
			return nil, chunkError(plan, err)
		}
		triesOf(ctx).account(account.session.accountID)
		callCtx, cancel := r.limit(ctx, account, shared)
		located := r.locate(callCtx, account, shared)
		var payload []byte
		if err = located.err; err == nil && located.document.Size != r.size {
			err = fmt.Errorf("%w: account sees %d, stream reads %d", ErrSizeMismatch, located.document.Size, r.size)
		}
		if err == nil && located.document.Location.ID != r.document {
			err = errDocumentReplaced
		}
		if err == nil {
			payload, err = located.source.fetch(context.WithValue(callCtx, takenKey{}, &taken), r.reader, plan, func() bool { return r.accounts.others(account) })
		}
		cancel()
		r.accounts.done(account, err == nil)
		var flood *floodedError
		switch {
		case err == nil:
			for _, other := range failed { // the next reads go to an account that works
				if other == account {
					continue
				}
				other.session.documents.forget(ctx, other.session.clientID, r.request)
			}
			return payload, nil
		case ctx.Err() != nil:
			return nil, err
		case errors.As(err, &flood):
			floods[account]++
			last = flood.cause
		case tgerr.Is(err, "LIMIT_INVALID", "OFFSET_INVALID"):
			return nil, err // about the plan, not the account
		case !r.accounts.drop(ctx, account, err) && !((shared || located.limited && located.err != nil) && r.forget(account, err)):
			return nil, err
		default:
			late = late || errors.Is(err, context.DeadlineExceeded)
			if located.err == nil && !aboutDocument(err) {
				failed = append(failed, account)
			}
		}
	}
}

var errDocumentReplaced error = logging.Reason("the Telegram message has another document now")

func chunkError(plan telegramReadPlan, err error) error {
	return fmt.Errorf("download Telegram document chunk at %d: %w", plan.offset, err)
}

// rangeSource sends the upload.getFile requests of one range on one account.
type rangeSource struct {
	api     *tg.Client
	refresh func(context.Context) (*tg.InputDocumentFileLocation, error)
	slot    *floodGateSlot
	dc      int // of the document, zero if unknown

	refreshMu sync.Mutex
	mu        sync.RWMutex
	location  *tg.InputDocumentFileLocation
}

func newRangeSource(api *tg.Client, document cachedDocumentLocation, refresh func(context.Context) (*tg.InputDocumentFileLocation, error)) *rangeSource {
	return &rangeSource{api: api, location: document.Location, dc: document.DC, refresh: refresh, slot: &floodGateSlot{}}
}

func (s *rangeSource) current() *tg.InputDocumentFileLocation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.location
}

// fetch returns a timeout after the first attempt when moveOn reports another
// account, which can then take the chunk. It may have joined during the attempt.
func (s *rangeSource) fetch(ctx context.Context, r *telegramRangeReader, plan telegramReadPlan, moveOn func() bool) ([]byte, error) {
	ctx = withDocumentDC(context.WithValue(ctx, floodGateSlotKey{}, s.slot), s.dc)
	var taken atomic.Bool
	if !s.slot.failFast {
		ctx = context.WithValue(ctx, takenKey{}, &taken)
	}
	usedLocation := s.current()
	download := func(callCtx context.Context, loc *tg.InputDocumentFileLocation) (tg.UploadFileClass, error) {
		return s.api.UploadGetFile(callCtx, &tg.UploadGetFileRequest{
			Location: loc,
			Offset:   plan.offset,
			Limit:    plan.limit,
			Precise:  true,
		})
	}

	end := plan.skip + plan.length
	var response tg.UploadFileClass
	var err error
	for range r.attempts {
		// A flood wait is not charged to the attempt timeout.
		if !s.slot.failFast {
			var counted bool
			if counted, err = s.slot.waitTurn(ctx); err != nil {
				break
			}
			taken.Store(counted)
		}
		attemptCtx, attemptCancel := context.WithTimeout(ctx, r.timeout)
		response, err = download(attemptCtx, usedLocation)
		if _, expired := tgerr.AsType(err, "FILE_REFERENCE_EXPIRED"); expired && s.refresh != nil {
			s.refreshMu.Lock()
			latestLocation := s.current()
			if latestLocation == usedLocation {
				refreshed, refreshErr := s.refresh(attemptCtx)
				if refreshErr != nil {
					err = refreshErr
				} else {
					s.mu.Lock()
					s.location = refreshed
					s.mu.Unlock()
					latestLocation = refreshed
				}
			}
			s.refreshMu.Unlock()
			if latestLocation != nil && latestLocation != usedLocation {
				usedLocation = latestLocation
				response, err = download(attemptCtx, latestLocation)
			}
		}
		attemptCancel()
		if err == nil {
			file, ok := response.(*tg.UploadFile)
			if !ok {
				return nil, fmt.Errorf("unexpected Telegram download response %T", response)
			}
			metrics.AddTelegramDownloadBytes(len(file.Bytes))
			if len(file.Bytes) >= end {
				return file.Bytes[plan.skip:end], nil
			}
			slog.WarnContext(ctx, "telegram.short_answer", "dc", s.dc, "offset", plan.offset, "limit", plan.limit, "bytes", len(file.Bytes))
			err = io.ErrUnexpectedEOF
			continue
		}
		if ctx.Err() != nil {
			err = ctx.Err()
			break
		}
		if errors.Is(err, context.DeadlineExceeded) && moveOn != nil && moveOn() {
			break
		}
		if !errors.Is(err, context.DeadlineExceeded) && !isTransientTelegramError(err) {
			break
		}
	}

	return nil, chunkError(plan, err)
}
