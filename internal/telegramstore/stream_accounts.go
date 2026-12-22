package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/metrics"
)

// widenRetryDelay is the pause after a search that found no further account.
const widenRetryDelay = time.Second

// streamAccounts are the Telegram accounts of one download session. It starts
// with the session's own account. While all of them wait out an upload.getFile
// flood, one further account at a time is leased, up to max.
type streamAccounts struct {
	ctx    context.Context // ends with the session
	cancel context.CancelFunc
	max    int
	lease  func(ctx context.Context, used []int64) (*gotdDownloadSession, error)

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
}

func newStreamAccounts(ctx context.Context, first *gotdDownloadSession, limit int, lease func(context.Context, []int64) (*gotdDownloadSession, error)) *streamAccounts {
	ctx, cancel := context.WithCancel(ctx)
	a := &streamAccounts{ctx: ctx, cancel: cancel, max: limit, lease: lease}
	a.join(first)
	return a
}

func (a *streamAccounts) join(session *gotdDownloadSession) {
	a.live = append(a.live, &streamAccount{session: session, slot: &floodGateSlot{failFast: true}})
	a.used = append(a.used, session.accountID)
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
	if account.session.accounts != a {
		_ = account.session.Close()
	}
}

func (a *streamAccounts) first() *streamAccount {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.live[0]
}

// drop takes a failed account out of the stream. It reports false for the last
// one, whose failure is the failure of the stream.
func (a *streamAccounts) drop(account *streamAccount) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	index := slices.Index(a.live, account)
	if index < 0 {
		return true
	}
	if len(a.live) == 1 {
		return false
	}
	a.live = slices.Delete(a.live, index, index+1)
	a.leave(account)
	return true
}

func (a *streamAccounts) done(account *streamAccount, served bool) {
	a.mu.Lock()
	account.active--
	report := served && !a.widened && account.session.accounts != a
	a.widened = a.widened || report
	a.mu.Unlock()
	if report {
		metrics.AddTelegramDownloadStreamWidened()
		slog.InfoContext(a.ctx, "telegram.download_stream_widened", "limit", a.max)
	}
}

// acquire returns the least busy account that may send upload.getFile now. When
// all of them must wait it looks for a further one, and waits for that search or
// for the first flood wait to pass, whichever ends first. floods counts the
// flood waits this chunk was answered with; last is the latest of them.
func (a *streamAccounts) acquire(ctx context.Context, floods map[*streamAccount]int, last error) (*streamAccount, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		a.mu.Lock()
		var free, soonest *streamAccount
		var shortest time.Duration
		for _, account := range a.live {
			if limit := int(account.slot.maxRetries.Load()); limit > 0 && floods[account] > limit {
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
			free.active++
			a.mu.Unlock()
			return free, nil
		}
		a.widen()
		opening, retryIn := a.opening, time.Until(a.retryAt)
		canWiden := !a.closed && len(a.live) < a.max
		a.mu.Unlock()

		if soonest == nil {
			if opening == nil {
				return nil, last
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
		if opening == nil {
			return nil, deadlineWithCause(err, last)
		}
		// The wait is too long to be served, but a further account may still come.
		waitEither(ctx, opening)
	}
}

func waitEither(a, b context.Context) {
	select {
	case <-a.Done():
	case <-b.Done():
	}
}

// widen starts the search for a further account unless one runs, the limit is
// reached, or the last search was just now. The caller holds the lock.
func (a *streamAccounts) widen() {
	if a.closed || a.opening != nil || len(a.live) >= a.max || time.Now().Before(a.retryAt) {
		return
	}
	opening, opened := context.WithCancel(context.Background())
	a.opening = opening
	used := slices.Clone(a.used)
	go func() {
		defer opened()
		session, err := a.lease(a.ctx, used)
		a.mu.Lock()
		defer a.mu.Unlock()
		a.opening = nil
		switch {
		case err != nil:
			a.retryAt = time.Now().Add(widenRetryDelay)
		case a.closed:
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

	mu      sync.Mutex
	sources map[*streamAccount]*accountSource
}

type accountSource struct {
	ready    chan struct{} // closed when the other fields are set
	source   *rangeSource
	document cachedDocumentLocation
	err      error
}

func (a *streamAccounts) fillRange(ctx context.Context, request RangeRequest, reader *telegramRangeReader) error {
	r := &accountRange{accounts: a, reader: reader, request: request, sources: make(map[*streamAccount]*accountSource)}
	for {
		account := a.first()
		located := r.locate(ctx, account)
		if located.err == nil {
			r.size = located.document.Size
			return fillRangeWithLocation(ctx, request, reader, located.document, r.fetch)
		}
		if ctx.Err() != nil || !a.drop(account) {
			return located.err
		}
	}
}

// locate resolves the document on the account, once for all chunks of the range.
func (r *accountRange) locate(ctx context.Context, account *streamAccount) *accountSource {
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
	located = &accountSource{ready: make(chan struct{})}
	r.sources[account] = located
	r.mu.Unlock()
	defer close(located.ready)
	session := account.session
	api, err := session.client()
	if err != nil {
		located.err = err
		return located
	}
	if session.accounts != r.accounts {
		// The stream can go on without a further account, so do not wait long for it.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.reader.timeout)
		defer cancel()
	}
	located.document, located.err = session.documentLocation(ctx, api, r.request.ChannelID, r.request.MessageID)
	located.source = session.rangeSource(api, r.request, located.document)
	located.source.slot = account.slot
	return located
}

func (r *accountRange) fetch(ctx context.Context, plan telegramReadPlan) ([]byte, error) {
	floods := make(map[*streamAccount]int)
	var last error
	for {
		account, err := r.accounts.acquire(ctx, floods, last)
		if err != nil {
			return nil, chunkError(plan, err)
		}
		located := r.locate(ctx, account)
		var payload []byte
		if err = located.err; err == nil && located.document.Size != r.size {
			err = fmt.Errorf("%w: account sees %d, stream reads %d", ErrSizeMismatch, located.document.Size, r.size)
		}
		if err == nil {
			payload, err = located.source.fetch(ctx, r.reader, plan)
		}
		r.accounts.done(account, err == nil)
		var flood *floodedError
		switch {
		case err == nil:
			return payload, nil
		case ctx.Err() != nil:
			return nil, err
		case errors.As(err, &flood):
			floods[account]++
			last = flood.cause
		case tgerr.Is(err, "LIMIT_INVALID", "OFFSET_INVALID"):
			return nil, err // about the plan, not the account
		case !r.accounts.drop(account):
			return nil, err
		}
	}
}

func chunkError(plan telegramReadPlan, err error) error {
	return fmt.Errorf("download Telegram document chunk at %d: %w", plan.offset, err)
}

// rangeSource sends the upload.getFile requests of one range on one account.
type rangeSource struct {
	api     *tg.Client
	refresh func(context.Context) (*tg.InputDocumentFileLocation, error)
	slot    *floodGateSlot

	refreshMu sync.Mutex
	mu        sync.RWMutex
	location  *tg.InputDocumentFileLocation
}

func newRangeSource(api *tg.Client, location *tg.InputDocumentFileLocation, refresh func(context.Context) (*tg.InputDocumentFileLocation, error)) *rangeSource {
	return &rangeSource{api: api, location: location, refresh: refresh, slot: &floodGateSlot{}}
}

func (s *rangeSource) current() *tg.InputDocumentFileLocation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.location
}

func (s *rangeSource) fetch(ctx context.Context, r *telegramRangeReader, plan telegramReadPlan) ([]byte, error) {
	ctx = context.WithValue(ctx, floodGateSlotKey{}, s.slot)
	usedLocation := s.current()
	download := func(callCtx context.Context, loc *tg.InputDocumentFileLocation) (tg.UploadFileClass, error) {
		return s.api.UploadGetFile(callCtx, &tg.UploadGetFileRequest{
			Location: loc,
			Offset:   plan.offset,
			Limit:    plan.limit,
			Precise:  true,
		})
	}

	var response tg.UploadFileClass
	var err error
	for range r.attempts {
		// A flood wait is not charged to the attempt timeout.
		if !s.slot.failFast {
			if err = s.slot.Wait(ctx, tg.UploadGetFileRequestTypeID); err != nil {
				break
			}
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
			break
		}
		if ctx.Err() != nil {
			err = ctx.Err()
			break
		}
		if !errors.Is(err, context.DeadlineExceeded) && !isTransientTelegramError(err) {
			break
		}
	}

	if err != nil {
		return nil, chunkError(plan, err)
	}
	file, ok := response.(*tg.UploadFile)
	if !ok {
		return nil, fmt.Errorf("unexpected Telegram download response %T", response)
	}
	metrics.AddTelegramDownloadBytes(len(file.Bytes))
	end := plan.skip + plan.length
	if len(file.Bytes) < end {
		return nil, io.ErrUnexpectedEOF
	}
	return file.Bytes[plan.skip:end], nil
}
