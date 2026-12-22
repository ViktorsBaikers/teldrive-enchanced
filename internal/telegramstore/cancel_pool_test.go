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
	api, closePool, err := factory.pooledAPI(client, 42, size)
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
		safe := newCancelSafePool(dc.pool(size), size)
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
		if dc.sent.Load() != chunks || dc.conns.Load() != size {
			t.Errorf("requests = %d, connections = %d; want %d, %d", dc.sent.Load(), dc.conns.Load(), chunks, size)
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
	safe := newCancelSafePool(dc.pool(2), 2)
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
	client, err := factory.NewForAccount(&session.StorageMemory{}, 42, func(telegram.ConnectionState) { once.Do(func() { close(connecting) }) })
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
