package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/gotd/td/tg"

	"github.com/tgdrive/teldrive/v2/internal/cache"
	"github.com/tgdrive/teldrive/v2/internal/logging"
)

const (
	defaultDownloadClientIdleTimeout = 5 * time.Minute
	minDownloadClientReapInterval    = time.Second
)

var (
	ErrDownloadClientPoolClosed = error(logging.Reason("Telegram download client pool is closed"))
	// ErrNoFurtherAccount reports that no account can join a stream right now.
	ErrNoFurtherAccount = error(logging.Reason("no further Telegram account is free"))
)

// AccountLease reserves active load on the Telegram account chosen for one unit
// of work until Release is called.
type AccountLease interface {
	// AccountID identifies the Telegram account (user or bot) behind the lease.
	AccountID() int64
	// RunPooled runs fn on a client bound to the leased account. The client may
	// keep running after Release; only leased work counts as account load, not
	// the idle client.
	RunPooled(ctx context.Context, connections int, fn func(context.Context, *tg.Client) error) error
	// Release returns the reserved load. It is safe to call more than once.
	Release()
}

// AccountLeaser chooses the Telegram account that serves the next unit of work.
// With used accounts it chooses a further one for the same work: a bot that is
// not used and may send upload.getFile now, never the user's own account, or it
// returns ErrNoFurtherAccount. OperationManage always gets the user's own account.
// Accounts for which KnowsDocument of ctx is true come first: Telegram limits the lookups of each.
type AccountLeaser interface {
	LeaseAccount(ctx context.Context, userID int64, operation Operation, connections int, used ...int64) (AccountLease, error)
}

type DownloadClientPoolConfig struct {
	ReadBuffers int
	// ReadParallel is the fetch limit of one session and so the load it reserves
	// on its account.
	ReadParallel int
	// StreamBots is the most accounts one session uses at a time: it leases a
	// further one when Telegram makes the others wait. Zero means one.
	StreamBots int
	// PoolConnections is the most connections each warm client opens per DC, on
	// demand. It does not change account load. Zero means ReadParallel.
	PoolConnections int
	// IdleTimeout is how long a warm client without sessions stays open. Zero
	// means five minutes.
	IdleTimeout time.Duration
}

// Accounts that cannot connect are out of use for a while, also for uploads. When unreachableLimit
// of them fail and no account gets an answer in between, the network is at fault: then streams look
// for no further one for unreachablePause.
const (
	unreachableLimit = 3
	unreachablePause = 30 * time.Second
)

// DownloadClientPool keeps one authenticated download client warm per user and
// Telegram account. Each download session leases an account from the
// AccountLeaser, so account selection happens per session, and reuses the warm
// client for that account or starts one.
type DownloadClientPool struct {
	leaser    AccountLeaser
	config    DownloadClientPoolConfig
	documents *documentLookup
	ctx       context.Context
	cancel    context.CancelFunc

	mu      sync.Mutex
	entries map[downloadClientKey]*downloadClientEntry
	closed  bool
	done    chan struct{}

	unreachable   int // accounts that could not connect since the last answer of Telegram
	unreachableAt time.Time
}

type downloadClientKey struct {
	userID    int64
	accountID int64
}

type downloadClientEntry struct {
	key      downloadClientKey
	clientID int64
	ctx      context.Context
	cancel   context.CancelFunc
	ready    chan struct{}
	done     chan struct{}
	api      *tg.Client
	running  context.Context // of the client; nil until it is ready
	err      error
	refs     int
	lastUsed time.Time
	slot     *floodGateSlot
}

func NewDownloadClientPool(leaser AccountLeaser, config DownloadClientPoolConfig, c cache.Cacher) (*DownloadClientPool, error) {
	if leaser == nil {
		return nil, ErrInvalidRequest
	}
	if config.ReadBuffers <= 0 {
		config.ReadBuffers = defaultTelegramReadBuffers
	}
	if config.ReadParallel <= 0 {
		config.ReadParallel = defaultTelegramReadParallel
	}
	if config.PoolConnections <= 0 {
		config.PoolConnections = config.ReadParallel
	}
	if config.IdleTimeout <= 0 {
		config.IdleTimeout = defaultDownloadClientIdleTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	pool := &DownloadClientPool{
		leaser: leaser, config: config, documents: &documentLookup{cache: c}, ctx: ctx, cancel: cancel,
		entries: make(map[downloadClientKey]*downloadClientEntry), done: make(chan struct{}),
	}
	go pool.reap()
	return pool, nil
}

// OpenDownloadSession leases an account and returns a session on its warm
// client. When that client does not start, another account is leased.
func (p *DownloadClientPool) OpenDownloadSession(ctx context.Context, userID int64) (DownloadSession, error) {
	if p == nil || userID <= 0 {
		return nil, ErrInvalidRequest
	}
	if message, ok := ctx.Value(downloadMessageKey{}).(downloadMessage); ok {
		ctx = WithKnowsDocument(ctx, func(accountID int64) bool {
			return p.documents.known(ctx, accountID, message.channelID, message.messageID)
		})
	}
	avoided := AvoidedAccounts(ctx)
	session, err := p.leaseSession(ctx, userID, avoided...)
	if len(avoided) > 0 && errors.Is(err, ErrNoFurtherAccount) {
		session, err = p.leaseSession(ctx, userID)
	}
	if err != nil {
		return nil, err
	}
	if p.config.StreamBots > 1 {
		session.accounts = newStreamAccounts(ctx, session, p.config.StreamBots, func(ctx context.Context, used []int64) (*gotdDownloadSession, error) {
			if p.networkGone() {
				return nil, ErrNoFurtherAccount
			}
			return p.leaseSession(ctx, userID, used...)
		})
		session.accounts.owner = func(ctx context.Context) (*gotdDownloadSession, error) {
			return p.openDownloadSession(ctx, userID, OperationManage)
		}
		session.accounts.answered = p.answered
	}
	return session, nil
}

func (p *DownloadClientPool) answered() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unreachable = 0
}

// networkGone lets one search for all streams pass after each pause.
func (p *DownloadClientPool) networkGone() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.unreachable < unreachableLimit {
		return false
	}
	if time.Since(p.unreachableAt) < unreachablePause {
		return true
	}
	p.unreachableAt = time.Now()
	return false
}

// openWithin gives the client of the leased account a limited time to get ready.
func (p *DownloadClientPool) openWithin(ctx context.Context, limit time.Duration, userID int64, used ...int64) (*gotdDownloadSession, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	return p.openDownloadSession(ctx, userID, OperationDownload, used...)
}

// leaseSession goes on to another account when one is revoked or its client does not start.
// The search for a further account has its limit in ctx; without one, each has startTimeout.
func (p *DownloadClientPool) leaseSession(ctx context.Context, userID int64, used ...int64) (*gotdDownloadSession, error) {
	started := time.Now()
	further := len(used) > 0
	var failure error
	var stuckOnce bool
	var failed []int64
	giveUp := func(err error) (*gotdDownloadSession, error) {
		if further || !stuckOnce || ctx.Err() != nil {
			return nil, err
		}
		// On a slow network an account that was not ready in time may only need longer.
		session, err := p.openWithin(ctx, slowStartTimeout, userID, failed...)
		if errors.Is(err, ErrNoFurtherAccount) { // one that must wait is only leased without exclusions
			session, err = p.openWithin(ctx, slowStartTimeout, userID)
		}
		return session, err
	}
	for tried := 1; ; tried++ {
		var session *gotdDownloadSession
		var err error
		if further {
			session, err = p.openDownloadSession(ctx, userID, OperationDownload, used...)
		} else {
			session, err = p.openWithin(ctx, startTimeout, userID, used...)
		}
		if err == nil {
			return session, nil
		}
		if errors.Is(err, ErrNoFurtherAccount) && failure != nil {
			return giveUp(failure)
		}
		if errors.Is(err, ErrAccountRevoked) {
			tried--
			continue
		}
		var accountID int64
		if start, ok := errors.AsType[*accountStartError](err); ok {
			accountID = start.accountID
			failed = append(failed, accountID)
		} else if stuck, ok := errors.AsType[*accountStuckError](err); ok {
			accountID = stuck.accountID
			stuckOnce = true
		}
		if accountID == 0 || ctx.Err() != nil || !MayTryAnotherAccount(tried, started) || p.networkGone() {
			return giveUp(err)
		}
		failure = err
		used = append(slices.Clip(used), accountID)
	}
}

func (p *DownloadClientPool) openDownloadSession(ctx context.Context, userID int64, operation Operation, used ...int64) (*gotdDownloadSession, error) {
	lease, err := p.leaser.LeaseAccount(ctx, userID, operation, p.config.ReadParallel, used...)
	if err != nil {
		return nil, err
	}
	entry, created, err := p.lease(downloadClientKey{userID: userID, accountID: lease.AccountID()})
	if err != nil {
		lease.Release()
		return nil, err
	}
	if created {
		p.start(entry, lease)
	}
	release := func() {
		p.release(entry)
		lease.Release()
	}
	select {
	case <-entry.ready:
		p.mu.Lock()
		api, runErr := entry.api, entry.err
		p.mu.Unlock()
		if api == nil {
			release()
			if runErr == nil {
				runErr = ErrClientUnavailable
			}
			return nil, &accountStartError{accountID: entry.key.accountID, err: runErr}
		}
		return &gotdDownloadSession{
			clientID:             entry.clientID,
			accountID:            entry.key.accountID,
			userID:               entry.key.userID,
			clientFn:             func() (*tg.Client, error) { return p.client(entry, api) },
			closeFn:              func() error { release(); return nil },
			downloadReadBuffers:  p.config.ReadBuffers,
			downloadReadParallel: p.config.ReadParallel,
			documents:            p.documents,
			slot:                 entry.slot,
		}, nil
	case <-ctx.Done():
		release()
		return nil, &accountStuckError{accountID: entry.key.accountID, err: ctx.Err()}
	case <-p.ctx.Done():
		release()
		return nil, ErrDownloadClientPoolClosed
	}
}

// accountStuckError reports that the caller's context ended before the client of
// the leased account was ready.
type accountStuckError struct {
	accountID int64
	err       error
}

func (e *accountStuckError) Error() string { return e.err.Error() }
func (e *accountStuckError) Unwrap() error { return e.err }

// accountStartError reports that the client of the leased account ended before it was ready.
type accountStartError struct {
	accountID int64
	err       error
}

func (e *accountStartError) Error() string { return e.err.Error() }
func (e *accountStartError) Unwrap() error { return e.err }

// lease returns the live warm client for key, or registers a new one that the
// caller must start.
func (p *DownloadClientPool) lease(key downloadClientKey) (*downloadClientEntry, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, false, ErrDownloadClientPoolClosed
	}
	if entry := p.entries[key]; entry != nil && entry.err == nil && entry.ctx.Err() == nil && (entry.running == nil || entry.running.Err() == nil) {
		entry.refs++
		return entry, false, nil
	}
	entryCtx, cancel := context.WithCancel(p.ctx)
	entry := &downloadClientEntry{
		key: key, ctx: entryCtx, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{}), refs: 1, lastUsed: time.Now(),
		slot: &floodGateSlot{failFast: true, owner: key.accountID == key.userID},
	}
	p.entries[key] = entry
	return entry, true, nil
}

// start runs the warm client through the lease that created it. The client
// outlives that lease; later sessions take their own leases on the account.
func (p *DownloadClientPool) start(entry *downloadClientEntry, lease AccountLease) {
	go func() {
		ready := sync.Once{}
		connected := false
		err := lease.RunPooled(entry.ctx, p.config.PoolConnections, func(runCtx context.Context, api *tg.Client) error {
			p.mu.Lock()
			p.unreachable = 0
			connected = true
			entry.api, entry.running = api, runCtx
			entry.clientID, _ = ClientID(runCtx)
			p.mu.Unlock()
			ready.Do(func() { close(entry.ready) })
			<-runCtx.Done()
			return runCtx.Err()
		})
		p.mu.Lock()
		if !connected && errors.Is(err, ErrAccountUnreachable) {
			p.unreachable++
			p.unreachableAt = time.Now()
		}
		entry.api = nil
		entry.err = fmt.Errorf("run pooled Telegram download client: %w", err)
		if p.entries[entry.key] == entry {
			delete(p.entries, entry.key)
		}
		p.mu.Unlock()
		ready.Do(func() { close(entry.ready) })
		close(entry.done)
	}()
}

func (p *DownloadClientPool) client(entry *downloadClientEntry, expected *tg.Client) (*tg.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || entry.refs <= 0 || entry.api == nil || entry.api != expected || entry.err != nil {
		return nil, ErrClientUnavailable
	}
	return entry.api, nil
}

func (p *DownloadClientPool) release(entry *downloadClientEntry) {
	p.mu.Lock()
	if entry.refs > 0 {
		entry.refs--
		if entry.refs == 0 {
			entry.lastUsed = time.Now()
		}
	}
	p.mu.Unlock()
}

func (p *DownloadClientPool) reap() {
	interval := max(p.config.IdleTimeout/2, minDownloadClientReapInterval)
	ticker := time.NewTicker(interval)
	defer func() {
		ticker.Stop()
		close(p.done)
	}()
	for {
		select {
		case now := <-ticker.C:
			p.reapIdle(now)
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *DownloadClientPool) reapIdle(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, entry := range p.entries {
		if entry.refs == 0 && now.Sub(entry.lastUsed) >= p.config.IdleTimeout {
			entry.cancel()
		}
	}
}

func (p *DownloadClientPool) Close(ctx context.Context) error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		p.cancel()
	}
	entries := make([]*downloadClientEntry, 0, len(p.entries))
	for _, entry := range p.entries {
		entries = append(entries, entry)
	}
	p.mu.Unlock()

	for _, entry := range entries {
		select {
		case <-entry.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
