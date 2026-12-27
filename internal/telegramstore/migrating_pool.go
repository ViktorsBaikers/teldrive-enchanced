package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/logging"
)

var errMigratingPoolClosed = error(logging.Reason("Telegram connection pool closed"))

type dcPoolEntry struct {
	ready chan struct{}
	pool  telegram.CloseInvoker
	api   tg.Invoker
	err   error
}

// migratingPool mirrors gotd's invokeDirect/invokeSub handling for file and
// stats redirects without migrating the primary session. Unlike invokeSub's
// single-connection pool, target pools retain the configured connection count.
// Each request starts on the home DC: different files may live on different DCs.
// With media, file reads start on the DC of the file and use its media-only pool.
type migratingPool struct {
	home   telegram.CloseInvoker
	homeDC int // zero if unknown
	api    tg.Invoker
	open   func(context.Context, int) (telegram.CloseInvoker, error)
	wrap   func(tg.Invoker) tg.Invoker
	mu     sync.Mutex
	pools  map[int]*dcPoolEntry
	closed bool
	media  *mediaRoutes // nil: file reads use the regular pools
	// smallPart is set while the home pool sends a part of a small file.
	smallPart atomic.Bool
	saves     *mediaRoutes // nil: the parts of uploads do; they go to the home DC
}

// OpenMediaConnections opens the media-only connections to the home DC of a client of PooledAPI.
func OpenMediaConnections(api *tg.Client, connections int) {
	if p, ok := api.Invoker().(*migratingPool); ok && p.media != nil && p.homeDC > 0 {
		p.media.openAhead(connections)
	}
}

func newMigratingPool(home telegram.CloseInvoker, open func(context.Context, int) (telegram.CloseInvoker, error), wrap func(tg.Invoker) tg.Invoker) *migratingPool {
	return &migratingPool{home: home, api: wrap(home), open: open, wrap: wrap, pools: make(map[int]*dcPoolEntry)}
}

func (p *migratingPool) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) (err error) {
	start, migrated := time.Now(), false
	defer func() { observeRPC(input, start, migrated, err) }()
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return errMigratingPoolClosed
	}
	if _, file := output.(*tg.UploadFileBox); file && p.media != nil {
		if p.saves != nil {
			p.saves.cancel() // no upload follows a read
		}
		return p.invokeMedia(ctx, input, output, &migrated)
	}
	if p.saves != nil && p.homeDC > 0 {
		switch input.(type) {
		case *tg.UploadSaveBigFilePartRequest:
			return p.saves.invoke(ctx, p.homeDC, input, output)
		case *tg.UploadSaveFilePartRequest:
			// The connection of the home pool is open already. A file up to 10 MiB with
			// one part needs no other, and with more they start while that one works.
			if !p.smallPart.CompareAndSwap(false, true) {
				return p.saves.invoke(ctx, p.homeDC, input, output)
			}
			defer p.smallPart.Store(false)
		}
	}
	err = p.api.Invoke(ctx, input, output)
	rpcErr, ok := tgerr.As(err)
	if !ok || !rpcErr.IsOneOf("FILE_MIGRATE", "STATS_MIGRATE") || rpcErr.Argument <= 0 {
		return err
	}
	migrated = true
	return p.invokeSub(ctx, rpcErr.Argument, input, output)
}

func (p *migratingPool) invokeMedia(ctx context.Context, input bin.Encoder, output bin.Decoder, migrated *bool) error {
	var err error
	if dc := p.media.dc(ctx); dc > 0 {
		err = p.media.invoke(ctx, dc, input, output)
	} else {
		err = p.api.Invoke(ctx, input, output)
	}
	redirect, ok := tgerr.AsType(err, "FILE_MIGRATE")
	if !ok || redirect.Argument <= 0 {
		return err
	}
	*migrated = true
	return p.media.invoke(ctx, redirect.Argument, input, output)
}

func (p *migratingPool) invokeSub(ctx context.Context, dc int, input bin.Encoder, output bin.Decoder) error {
	entry, err := p.target(ctx, dc)
	if err != nil {
		return err
	}
	// Like gotd's invokeSub, invoke directly on the authorized target rather
	// than recursively redirecting or changing the primary session.
	return entry.api.Invoke(ctx, input, output)
}

// regular returns the pool to the regular addresses of dc, without middleware.
func (p *migratingPool) regular(ctx context.Context, dc int) (tg.Invoker, error) {
	if dc == p.homeDC {
		return p.home, nil
	}
	entry, err := p.target(ctx, dc)
	if err != nil {
		return nil, err
	}
	return entry.pool, nil
}

func (p *migratingPool) target(ctx context.Context, dc int) (*dcPoolEntry, error) {
	entry, err := p.openTarget(ctx, dc)
	if err != nil {
		return nil, fmt.Errorf("open Telegram target DC %d: %w", dc, err)
	}
	return entry, nil
}

func (p *migratingPool) openTarget(ctx context.Context, dc int) (*dcPoolEntry, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errMigratingPoolClosed
	}
	if entry, ok := p.pools[dc]; ok {
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-entry.ready:
			if ctx.Err() == nil && (errors.Is(entry.err, context.Canceled) || errors.Is(entry.err, context.DeadlineExceeded)) {
				// Another request opened the pool and ended. Its entry is gone, and
				// one waiter opens next, so each attempt returns at least one request.
				return p.openTarget(ctx, dc)
			}
			return entry, entry.err
		}
	}
	entry := &dcPoolEntry{ready: make(chan struct{})}
	p.pools[dc] = entry
	p.mu.Unlock()

	pool, err := p.open(ctx, dc)
	p.mu.Lock()
	if p.closed && err == nil {
		err = errors.Join(errMigratingPoolClosed, pool.Close())
	}
	if err != nil {
		// A cancelled request or failed authorization must not poison later reads.
		delete(p.pools, dc)
	} else {
		entry.pool, entry.api = pool, p.wrap(pool)
	}
	entry.err = err
	close(entry.ready)
	p.mu.Unlock()
	return entry, entry.err
}

func (p *migratingPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	var pools []telegram.CloseInvoker
	for _, entry := range p.pools {
		if entry.pool != nil {
			pools = append(pools, entry.pool)
		}
	}
	p.mu.Unlock()
	var mediaErr error
	if p.media != nil {
		mediaErr = p.media.close()
	}
	if p.saves != nil {
		mediaErr = errors.Join(mediaErr, p.saves.close())
	}
	err := errors.Join(mediaErr, p.home.Close())
	for _, pool := range pools {
		err = errors.Join(err, pool.Close())
	}
	if p.media != nil {
		p.media.requests.Wait()
	}
	return err
}
