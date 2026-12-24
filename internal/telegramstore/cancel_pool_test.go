package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/pool"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"
)

const fakeOpenTime = 50 * time.Millisecond

// fakeDC is a real gotd pool on fake connections. Like the MTProto engine, a
// connection counts a request as sent only when its encoding succeeded.
type fakeDC struct {
	open   time.Duration // zero: a connection never gets ready
	outage time.Time     // until then a connection is lost one second after its start
	answer func(ctx context.Context, conn *fakeConn, output bin.Decoder) error
	conns  atomic.Int32
	sent   atomic.Int32
	kills  sync.Map // of the connections of pacedPool, by id
}

func (d *fakeDC) killAll() {
	d.kills.Range(func(_, kill any) bool { kill.(context.CancelFunc)(); return true })
}

type fakeConn struct {
	dc    *fakeDC
	id    int32
	ready chan struct{}
	lost  context.Context
	kill  context.CancelFunc
}

func (d *fakeDC) pool(size int64) *pool.DC {
	return pool.NewDC(context.Background(), 2, func() pool.Conn {
		lost, kill := context.WithCancel(context.Background())
		return &fakeConn{dc: d, id: d.conns.Add(1), ready: make(chan struct{}), lost: lost, kill: kill}
	}, pool.DCOptions{MaxOpenConnections: size})
}

func (c *fakeConn) Run(ctx context.Context) error {
	if time.Now().Before(c.dc.outage) {
		select {
		case <-time.After(time.Second):
			return errors.New("connection refused")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var opened <-chan time.Time
	if c.dc.open > 0 {
		opened = time.After(c.dc.open)
	}
	for {
		select {
		case <-opened:
			close(c.ready)
		case <-c.lost.Done():
			return errors.New("connection lost")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *fakeConn) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if c.lost.Err() != nil {
		return rpc.ErrEngineClosed
	}
	if err := input.Encode(&bin.Buffer{}); err != nil {
		return fmt.Errorf("send: %w", err)
	}
	c.dc.sent.Add(1)
	if c.dc.answer != nil {
		return c.dc.answer(ctx, c, output)
	}
	return serveOneByte(ctx, c, output)
}

func (c *fakeConn) Ping(context.Context) error { return nil }
func (c *fakeConn) Ready() <-chan struct{}     { return c.ready }

func serveOneByte(_ context.Context, _ *fakeConn, output bin.Decoder) error {
	output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: []byte{1}}
	return nil
}

// fakePooledAPI is the API that PooledAPI returns, with fake connections. A nil
// target serves every request on the home DC.
func fakePooledAPI(t *testing.T, home, target *fakeDC, size int) (*tg.Client, func() error) {
	t.Helper()
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	client := &recordingDCPoolClient{home: home.pool(int64(size)), openDC: func(_ context.Context, _ int, size int64) (telegram.CloseInvoker, error) {
		return target.pool(size), nil
	}}
	api, closePool, err := factory.pooledAPI(client, 42, size, newRedialPacer(nil))
	if err != nil {
		t.Fatal(err)
	}
	return api, closePool
}

func getFile(ctx context.Context, api *tg.Client) error {
	_, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Limit: telegramReadAlign})
	return err
}

func getFileTimeout(api *tg.Client, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return getFile(ctx, api)
}

func TestPooledAPICancelledOpensKeepConnections(t *testing.T) {
	for _, size := range []int{1, 2, 4, 8} {
		for _, migrated := range []bool{false, true} {
			t.Run(fmt.Sprintf("size=%d/migrated=%t", size, migrated), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					home := &fakeDC{open: fakeOpenTime}
					served, target := home, (*fakeDC)(nil)
					if migrated {
						target = &fakeDC{open: fakeOpenTime}
						home.open, served = time.Nanosecond, target
						home.answer = func(context.Context, *fakeConn, bin.Decoder) error { return tgerr.New(303, "FILE_MIGRATE_4") }
					}
					api, closePool := fakePooledAPI(t, home, target, size)
					defer closePool()
					// One seek cancels every parallel open of a reader at once.
					ctx, cancel := context.WithCancel(context.Background())
					reader := newTelegramRangeReader(ctx, cancel, 1, size)
					filled := make(chan struct{})
					go func() {
						defer close(filled)
						reader.finish(reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, int64(size)*telegramReadChunk, nil))
					}()
					time.Sleep(5 * time.Millisecond)
					started := time.Now()
					cancel()
					if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, context.Canceled) {
						t.Errorf("cancelled read = %v, want context.Canceled", err)
					}
					<-filled
					if waited := time.Since(started); waited != 0 {
						t.Errorf("cancelled read returned after %s", waited)
					}
					if got := int(served.conns.Load()); got != size {
						t.Fatalf("connections opening = %d, want %d", got, size)
					}
					if err := getFileTimeout(api, time.Second); err != nil {
						t.Errorf("read after %d cancelled opens: %v", size, err)
					}
					if waited := time.Since(started); waited > fakeOpenTime {
						t.Errorf("read after cancelled opens waited %s", waited)
					}
					if got := served.sent.Load(); got != 1 {
						t.Errorf("requests sent = %d, want 1", got)
					}
					if got := int(served.conns.Load()); got != size {
						t.Errorf("connections = %d, want %d", got, size)
					}
				})
			})
		}
	}
}

func TestPooledAPIRepeatedCancels(t *testing.T) {
	const size, rounds = 4, 100
	before := runtime.NumGoroutine()
	dc := &fakeDC{open: 2 * time.Millisecond, answer: func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
		if rand.N(8) == 0 {
			// The connection is lost with the request; gotd reopens and resends.
			c.kill()
			return rpc.ErrEngineClosed
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
			return serveOneByte(ctx, c, output)
		}
	}}
	api, closePool := fakePooledAPI(t, dc, nil, size)
	for round := range rounds {
		var reads sync.WaitGroup
		for range 2 * size {
			reads.Go(func() {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(rand.N(5*time.Millisecond), cancel)
				defer cancel()
				if err := getFile(ctx, api); err != nil && !errors.Is(err, context.Canceled) {
					t.Errorf("round %d: %v", round, err)
				}
			})
		}
		reads.Wait()
	}
	// Every slot still serves: size reads run at the same time.
	var reads sync.WaitGroup
	for range size {
		reads.Go(func() {
			if err := getFileTimeout(api, 5*time.Second); err != nil {
				t.Errorf("read after %d rounds: %v", rounds, err)
			}
		})
	}
	reads.Wait()
	if err := closePool(); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("goroutines = %d, want %d", runtime.NumGoroutine(), before)
		}
	}
}

func TestPooledAPICancelWhileReconnecting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 2
		dc := &fakeDC{open: fakeOpenTime}
		dc.answer = func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
			if c.id <= size {
				time.Sleep(10 * time.Millisecond)
				c.kill()
				return rpc.ErrEngineClosed
			}
			return serveOneByte(ctx, c, output)
		}
		api, closePool := fakePooledAPI(t, dc, nil, size)
		defer closePool()
		var reads sync.WaitGroup
		for range size {
			// Connections open at 50 ms and are lost at 60 ms.
			reads.Go(func() {
				started := time.Now()
				if err := getFileTimeout(api, 80*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("read = %v, want deadline exceeded", err)
				}
				if waited := time.Since(started); waited != 80*time.Millisecond {
					t.Errorf("read returned after %s", waited)
				}
			})
		}
		reads.Wait()
		if err := getFileTimeout(api, time.Second); err != nil {
			t.Errorf("read after cancelled reconnects: %v", err)
		}
		if got := dc.sent.Load(); got != size+1 {
			t.Errorf("requests sent = %d, want %d", got, size+1)
		}
	})
}

func TestCancelSafePoolCancelsSentRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 2
		dc := &fakeDC{open: fakeOpenTime}
		dc.answer = func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
			if dc.sent.Load() > size {
				return serveOneByte(ctx, c, output)
			}
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) != 50*time.Millisecond {
				t.Errorf("connection sees deadline %v, %t", deadline, ok)
			}
			<-ctx.Done()
			return fmt.Errorf("rpcDoRequest: %w", ctx.Err())
		}
		// Without the middlewares, which map the error of a done context themselves.
		safe := newCancelSafePool(dc.pool(size), size, newRedialPacer(nil))
		defer safe.Close()
		api := tg.NewClient(safe)
		started := time.Now()
		var reads sync.WaitGroup
		for range size {
			reads.Go(func() {
				if err := getFileTimeout(api, 100*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					t.Errorf("read = %v, want only deadline exceeded", err)
				}
			})
		}
		reads.Wait()
		if err := getFileTimeout(api, time.Second); err != nil {
			t.Error(err)
		}
		if waited := time.Since(started); waited != 100*time.Millisecond || dc.sent.Load() != size+1 || dc.conns.Load() != size {
			t.Errorf("waited %s, sent %d, connections %d", waited, dc.sent.Load(), dc.conns.Load())
		}
	})
}

func TestPooledAPICloseEndsAbandonedOpens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dc := &fakeDC{}
		api, closePool := fakePooledAPI(t, dc, nil, 2)
		for range 2 {
			if err := getFileTimeout(api, time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("read = %v", err)
			}
		}
		started := time.Now()
		if err := closePool(); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		if waited := time.Since(started); waited != 0 {
			t.Errorf("close waited %s", waited)
		}
		if err := getFileTimeout(api, time.Second); !errors.Is(err, errMigratingPoolClosed) {
			t.Errorf("read after close = %v", err)
		}
		if dc.sent.Load() != 0 {
			t.Errorf("requests sent = %d", dc.sent.Load())
		}
	})
}

func TestPooledAPIWithoutCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size, chunks = 4, 40
		dc := &fakeDC{open: fakeOpenTime, answer: func(_ context.Context, _ *fakeConn, output bin.Decoder) error {
			time.Sleep(10 * time.Millisecond)
			output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: make([]byte, telegramReadChunk)}
			return nil
		}}
		api, closePool := fakePooledAPI(t, dc, nil, size)
		defer closePool()
		ctx, cancel := context.WithCancel(context.Background())
		reader := newTelegramRangeReader(ctx, cancel, chunks, 2*size)
		go func() {
			reader.finish(reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, chunks*telegramReadChunk, nil))
		}()
		n, err := io.Copy(io.Discard, reader)
		if err != nil || n != chunks*telegramReadChunk {
			t.Errorf("read %d bytes: %v", n, err)
		}
		reader.Close()
		// The first chunk takes two requests.
		if dc.sent.Load() != chunks+1 || dc.conns.Load() != size {
			t.Errorf("requests = %d, connections = %d; want %d, %d", dc.sent.Load(), dc.conns.Load(), chunks+1, size)
		}
	})
}

func TestPooledAPIAbandonedOpensSurviveOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 4
		// The first good connections are still opening one minute after the cancels.
		dc := &fakeDC{open: fakeOpenTime, outage: time.Now().Add(time.Minute)}
		api, closePool := fakePooledAPI(t, dc, nil, size)
		defer closePool()
		var reads sync.WaitGroup
		for range size {
			reads.Go(func() {
				if err := getFileTimeout(api, 5*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("read during the outage = %v", err)
				}
			})
		}
		reads.Wait()
		time.Sleep(2 * time.Minute)
		opened := dc.conns.Load()
		dc.answer = func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
			time.Sleep(10 * time.Millisecond)
			return serveOneByte(ctx, c, output)
		}
		started := time.Now()
		for range size {
			reads.Go(func() {
				if err := getFileTimeout(api, time.Second); err != nil {
					t.Errorf("read after the outage: %v", err)
				}
			})
		}
		reads.Wait()
		if waited := time.Since(started); waited != 10*time.Millisecond {
			t.Errorf("reads took %s, want all slots at once", waited)
		}
		if dc.sent.Load() != size || dc.conns.Load() != opened {
			t.Errorf("requests = %d, new connections = %d", dc.sent.Load(), dc.conns.Load()-opened)
		}
	})
}

type panicCodec struct{}

func (panicCodec) Encode(*bin.Buffer) error { panic("broken codec") }
func (panicCodec) Decode(*bin.Buffer) error { panic("broken codec") }

func TestCancelSafePoolReturnsPanicToCaller(t *testing.T) {
	dc := &fakeDC{open: time.Millisecond, answer: func(_ context.Context, _ *fakeConn, output bin.Decoder) error {
		return output.Decode(&bin.Buffer{})
	}}
	safe := newCancelSafePool(dc.pool(2), 2, newRedialPacer(nil))
	for name, call := range map[string]func() error{
		"encode": func() error { return safe.Invoke(context.Background(), panicCodec{}, &tg.UploadFileBox{}) },
		"decode": func() error {
			return safe.Invoke(context.Background(), &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}}, panicCodec{})
		},
	} {
		func() {
			defer func() {
				if got := recover(); got == nil || !strings.Contains(fmt.Sprint(got), "broken codec") {
					t.Errorf("%s panic at the caller = %v", name, got)
				}
			}()
			t.Errorf("%s returned %v", name, call())
		}()
	}
	if err := safe.Close(); err != nil && !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
}

func TestPooledCallDropsAbandonedInput(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	call := &pooledCall{Context: ctx, cancel: cancel, caller: ctx, input: &tg.UploadSaveBigFilePartRequest{Bytes: make([]byte, 1)}}
	if !call.abandon() || call.input != nil {
		t.Errorf("abandoned call keeps its input %v", call.input)
	}
}

// failingResolver opens connections that fail at once. It blocks after limit
// dials, because a loop without a pause would never let the fake clock advance.
type failingResolver struct {
	dcs.Resolver
	accept bool // the peer accepts, reads the start of the key exchange, and hangs up
	limit  int32
	dials  atomic.Int32
}

func (r *failingResolver) Primary(ctx context.Context, _ int, _ dcs.List) (transport.Conn, error) {
	if r.dials.Add(1) > r.limit {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if !r.accept {
		return nil, errors.New("connection refused")
	}
	local, peer := net.Pipe()
	go func() {
		_, _ = io.ReadFull(peer, make([]byte, 16))
		peer.Close()
	}()
	return transport.Intermediate.Handshake(local)
}

// runFailingClient runs a real client of the factory on resolver and calls fn
// with its pooled API while the primary connection keeps failing.
func runFailingClient(t *testing.T, resolver dcs.Resolver, size int, fn func(api *tg.Client, closePool func() error)) {
	t.Helper()
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	factory.resolver = resolver
	var once sync.Once
	connecting := make(chan struct{})
	client, err := factory.NewForAccount(&session.StorageMemory{}, 42, func(telegram.ConnectionState) { once.Do(func() { close(connecting) }) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		_ = client.Run(ctx, func(context.Context) error { return nil })
	}()
	<-connecting
	api, closePool, err := factory.PooledAPI(client, 42, size)
	if err != nil {
		t.Fatal(err)
	}
	fn(api, closePool)
	cancel()
	<-stopped
}

func TestPooledAPIPacesRedialsOfAbandonedOpens(t *testing.T) {
	for _, accept := range []bool{false, true} {
		t.Run(fmt.Sprintf("accept=%t", accept), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const size, seconds = 4, 60
				resolver := &failingResolver{accept: accept, limit: 5000}
				runFailingClient(t, resolver, size, func(api *tg.Client, closePool func() error) {
					before := resolver.dials.Load()
					var reads sync.WaitGroup
					for range size {
						reads.Go(func() {
							if err := getFileTimeout(api, 5*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
								t.Errorf("read = %v", err)
							}
						})
					}
					reads.Wait()
					time.Sleep(seconds * time.Second)
					// One dial per second and slot, the first dial and its retry at
					// once, and the primary connection with its own backoff.
					const most = size*(seconds+2) + seconds
					if got := resolver.dials.Load() - before; got < size*(seconds-1) || got > most {
						t.Errorf("dials in %d s for callers that left = %d, want at most %d", seconds, got, most)
					}
					time.Sleep(500 * time.Millisecond)
					started := time.Now()
					if err := closePool(); err != nil && !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
					if waited := time.Since(started); waited != 0 {
						t.Errorf("close during the pause waited %s", waited)
					}
				})
			})
		})
	}
}

type resolverFunc func(context.Context) (transport.Conn, error)

func (f resolverFunc) Primary(ctx context.Context, _ int, _ dcs.List) (transport.Conn, error) {
	return f(ctx)
}
func (f resolverFunc) MediaOnly(ctx context.Context, _ int, _ dcs.List) (transport.Conn, error) {
	return f(ctx)
}
func (f resolverFunc) CDN(ctx context.Context, _ int, _ dcs.List) (transport.Conn, error) {
	return f(ctx)
}

type nopConn struct{ transport.Conn }

func (nopConn) Close() error { return nil }

func TestRedialPacerDelays(t *testing.T) {
	for _, test := range []struct {
		name          string
		timeout       time.Duration
		second, third time.Duration
	}{
		{"default", 10 * time.Second, 0, time.Second},
		{"short dial timeout keeps time to dial", time.Second, 0, 500 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pacer := newRedialPacer(resolverFunc(func(ctx context.Context) (transport.Conn, error) { return nopConn{}, ctx.Err() }))
				dial := func(dc int) (transport.Conn, time.Duration) {
					ctx, cancel := context.WithTimeout(context.Background(), test.timeout)
					defer cancel()
					started := time.Now()
					conn, err := pacer.Primary(ctx, dc, dcs.List{})
					if err != nil {
						t.Fatal(err)
					}
					return conn, time.Since(started)
				}
				var conns []transport.Conn
				for range 4 {
					conn, waited := dial(2)
					if waited != 0 {
						t.Errorf("parallel open waited %s", waited)
					}
					conns = append(conns, conn)
				}
				conns[0].Close()
				conns[0].Close()
				for n, want := range []time.Duration{test.second, test.third} {
					conn, waited := dial(2)
					if waited != want {
						t.Errorf("redial %d waited %s, want %s", n+1, waited, want)
					}
					conn.Close()
				}
				if _, waited := dial(4); waited != 0 {
					t.Errorf("open to another DC waited %s", waited)
				}
				time.Sleep(redialInterval)
				for _, conn := range conns[1:] {
					conn.Close() // lived long enough: not a failed open
				}
				if _, waited := dial(2); waited != 0 {
					t.Errorf("open after the pause waited %s", waited)
				}
			})
		})
	}
}

// TestPooledAPIDoesNotPaceWaitingCallers runs the whole client: connections that
// end 40 ms after their dial are dialled again at once while a caller waits.
func TestPooledAPIDoesNotPaceWaitingCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size, life, wait = 4, 40 * time.Millisecond, 410 * time.Millisecond
		var dials atomic.Int32
		resolver := &hangingResolver{life: life, dials: &dials}
		runFailingClient(t, resolver, size, func(api *tg.Client, closePool func() error) {
			before := dials.Load()
			var reads sync.WaitGroup
			for range size {
				reads.Go(func() {
					if err := getFileTimeout(api, wait); !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("read = %v", err)
					}
				})
			}
			reads.Wait()
			if got := dials.Load() - before; got < size*int32(wait/life) {
				t.Errorf("dials in %s = %d, want %d without a pause", wait, got, size*int32(wait/life))
			}
			if err := closePool(); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		})
	})
}

func TestPooledAPIBoundsRedialsInOutage(t *testing.T) {
	for _, accept := range []bool{false, true} {
		t.Run(fmt.Sprintf("accept=%t", accept), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const size = 4
				resolver := &failingResolver{accept: accept, limit: 20000}
				runFailingClient(t, resolver, size, func(api *tg.Client, closePool func() error) {
					var reads sync.WaitGroup
					for range 2 * size { // callers come and go, but some always wait
						reads.Go(func() {
							for range 2 {
								if err := getFileTimeout(api, 10*time.Second); !errors.Is(err, context.DeadlineExceeded) {
									t.Errorf("read = %v", err)
								}
							}
						})
						time.Sleep(100 * time.Millisecond)
					}
					time.Sleep(200 * time.Millisecond)
					if got := resolver.dials.Load(); got > 60*size {
						t.Errorf("dials after 1 s = %d", got)
					}
					reads.Wait()
					if got := resolver.dials.Load(); got > 100*size {
						t.Errorf("dials after 20 s = %d", got)
					}
					if err := closePool(); err != nil && !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
				})
			})
		})
	}
}

// TestRedialPacerObservesRequests covers clients without PooledAPI. Each request
// of an old client opens a connection after several that end quickly.
func TestRedialPacerObservesRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const life = 40 * time.Millisecond
		pacer := newRedialPacer(resolverFunc(func(ctx context.Context) (transport.Conn, error) { return nopConn{}, ctx.Err() }))
		pacer.start()
		time.Sleep(time.Hour)
		redial := func(times int, life time.Duration) time.Duration {
			started := time.Now()
			err := pacer.observe(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
				for range times {
					conn, err := pacer.Primary(ctx, 2, dcs.List{})
					if err != nil {
						return err
					}
					time.Sleep(life)
					conn.Close()
				}
				return nil
			}))(context.Background(), nil, nil)
			if err != nil {
				t.Error(err)
			}
			return time.Since(started)
		}
		pacer.wait(true) // another request runs all the time
		defer pacer.wait(false)
		for range 3 {
			if took := redial(5, life); took != 5*life {
				t.Errorf("5 quick closes took %s, want %s", took, 5*life)
			}
		}
		if took := redial(80, 0); took < 10*time.Second {
			t.Errorf("80 instant failures took %s", took)
		}
	})
}

// hangingResolver opens connections whose peer never answers and hangs up.
type hangingResolver struct {
	dcs.Resolver
	life  time.Duration
	dials *atomic.Int32
}

func (r *hangingResolver) Primary(context.Context, int, dcs.List) (transport.Conn, error) {
	r.dials.Add(1)
	local, peer := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, peer) }()
	time.AfterFunc(r.life, func() { peer.Close() })
	return transport.Intermediate.Handshake(local)
}

// pacedFakeConn dials through a pacer. A bad one is lost 40 ms after its dial.
type pacedFakeConn struct {
	*fakeConn
	pacer *redialPacer
	bad   func(dial int32) bool
}

func (c pacedFakeConn) Run(ctx context.Context) error {
	conn, err := c.pacer.Primary(ctx, 2, dcs.List{})
	if err != nil {
		return err
	}
	defer conn.Close()
	if c.bad(c.id) {
		time.AfterFunc(40*time.Millisecond, c.kill)
	}
	return c.fakeConn.Run(ctx)
}

func pacedPool(dc *fakeDC, size int, bad func(dial int32) bool) *cancelSafePool {
	pacer := newRedialPacer(resolverFunc(func(ctx context.Context) (transport.Conn, error) { return nopConn{}, ctx.Err() }))
	return newCancelSafePool(pool.NewDC(context.Background(), 2, func() pool.Conn {
		lost, kill := context.WithCancel(context.Background())
		conn := pacedFakeConn{&fakeConn{dc: dc, id: dc.conns.Add(1), ready: make(chan struct{}), lost: lost, kill: kill}, pacer, bad}
		dc.kills.Store(conn.id, kill)
		return conn
	}, pool.DCOptions{MaxOpenConnections: int64(size)}), size, pacer)
}

func TestPooledOpensSurviveShortConnections(t *testing.T) {
	const rounds, life = 3, 40 * time.Millisecond
	for _, size := range []int{4, 32} {
		for _, open := range []time.Duration{10 * time.Millisecond, fakeOpenTime} { // lost with a request on it, or before it is ready
			t.Run(fmt.Sprintf("size=%d/open=%s", size, open), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					dc := &fakeDC{open: open, answer: func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
						select {
						case <-c.lost.Done():
							return rpc.ErrEngineClosed
						case <-time.After(life):
							return serveOneByte(ctx, c, output)
						}
					}}
					safe := pacedPool(dc, size, func(dial int32) bool { return dial <= rounds*int32(size) })
					defer safe.Close()
					started := time.Now()
					var reads sync.WaitGroup
					for range size {
						reads.Go(func() {
							if err := getFileTimeout(tg.NewClient(safe), 10*time.Second); err != nil {
								t.Error(err)
							}
						})
					}
					reads.Wait()
					// A gotd pool may miss a death while a request joins its queue
					// (pool.DC.acquire); that request waits for the next free connection.
					took, want := time.Since(started), (rounds+1)*life+open
					if took != want && (open > life || took != want+life) {
						t.Errorf("reads took %s, want %s", took, want)
					}
				})
			})
		}
	}
}

// Under steady load some caller always waits. That alone is no outage.
func TestPooledSteadyLoadKeepsQuickRedials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 4
		var bad atomic.Int32
		dc := &fakeDC{open: 10 * time.Millisecond, answer: func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
			select {
			case <-c.lost.Done():
				return rpc.ErrEngineClosed
			case <-time.After(100 * time.Millisecond):
				return serveOneByte(ctx, c, output)
			}
		}}
		safe := pacedPool(dc, size, func(int32) bool { return bad.Add(-1) >= 0 })
		defer safe.Close()
		started := time.Now()
		var worst atomic.Int64
		var reads sync.WaitGroup
		for range 3 * size {
			reads.Go(func() {
				for time.Since(started) < time.Minute {
					begun := time.Now()
					if err := getFileTimeout(tg.NewClient(safe), time.Minute); err != nil {
						t.Error(err)
					}
					worst.Store(max(worst.Load(), int64(time.Since(begun))))
				}
			})
		}
		time.Sleep(30 * time.Second)
		bad.Store(4 * size)
		dc.killAll()
		reads.Wait()
		if got := time.Duration(worst.Load()); got > time.Second {
			t.Errorf("slowest read = %s", got)
		}
	})
}

func TestClientAPIRequestCountsAsWaiting(t *testing.T) {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	client, err := factory.NewForAccount(&session.StorageMemory{}, 42, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	value, _ := factory.pacers.Load(weak.Make(client))
	pacer := value.(*redialPacer)
	pacer.started()
	before := pacer.since
	if err := getFileTimeout(client.API(), time.Millisecond); err == nil || pacer.since == before || pacer.waiting != 0 {
		t.Errorf("request = %v, waiting = %d, seen by the pacer = %t", err, pacer.waiting, pacer.since != before)
	}
}

func TestPooledCallerEndsPauseOfAbandonedOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const life = 40 * time.Millisecond
		var healed atomic.Bool
		dc := &fakeDC{open: fakeOpenTime, answer: func(ctx context.Context, c *fakeConn, output bin.Decoder) error {
			if !healed.Load() {
				time.Sleep(10 * time.Second)
			}
			return serveOneByte(ctx, c, output)
		}}
		safe := pacedPool(dc, 2, func(dial int32) bool { return dial > 1 && !healed.Load() })
		defer safe.Close()
		api := tg.NewClient(safe)
		var reads sync.WaitGroup
		reads.Go(func() { // a request in progress is not a caller without a connection
			if err := getFileTimeout(api, time.Minute); err != nil {
				t.Error(err)
			}
		})
		time.Sleep(fakeOpenTime)
		if err := getFileTimeout(api, life/2); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("read = %v", err)
		}
		time.Sleep(5500 * time.Millisecond)
		if got := dc.conns.Load(); got < 6 || got > 9 {
			t.Errorf("connections = %d, want one per second", got)
		}
		healed.Store(true)
		started := time.Now()
		if err := getFileTimeout(api, time.Minute); err != nil {
			t.Error(err)
		}
		if took := time.Since(started); took != fakeOpenTime {
			t.Errorf("read took %s, want %s", took, fakeOpenTime)
		}
		reads.Wait()
	})
}
