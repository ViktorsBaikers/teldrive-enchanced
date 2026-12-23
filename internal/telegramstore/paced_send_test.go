package telegramstore

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/crypto"
	"github.com/gotd/td/mtproto"
	"github.com/gotd/td/pool"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/transport"
)

// pipeResolver opens in-memory connections; serve gets the peer of each.
type pipeResolver struct {
	dials atomic.Int32
	serve func(dial int32, peer net.Conn)
}

func (r *pipeResolver) connect(context.Context, int, dcs.List) (transport.Conn, error) {
	local, peer := net.Pipe()
	go r.serve(r.dials.Add(1), peer)
	return transport.Intermediate.Handshake(local)
}

func (r *pipeResolver) Primary(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.connect(ctx, dc, list)
}
func (r *pipeResolver) MediaOnly(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.connect(ctx, dc, list)
}
func (r *pipeResolver) CDN(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	return r.connect(ctx, dc, list)
}

// readHeader reads the start of the transport protocol and nothing more.
func readHeader(_ int32, peer net.Conn) { _, _ = io.ReadFull(peer, make([]byte, 4)) }

// readSlowly takes 64 KiB every interval, so a file part needs 8 of them.
func readSlowly(interval time.Duration) func(int32, net.Conn) {
	return func(dial int32, peer net.Conn) {
		readHeader(dial, peer)
		for {
			time.Sleep(interval)
			if _, err := io.ReadFull(peer, make([]byte, 64<<10)); err != nil {
				return
			}
		}
	}
}

func filePart() *bin.Buffer { return &bin.Buffer{Buf: make([]byte, telegramUploadPart)} }

func TestPacedConnBoundsSend(t *testing.T) {
	background := func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }
	for _, test := range []struct {
		name    string
		peer    func(int32, net.Conn)
		context func() (context.Context, context.CancelFunc)
		sends   int
		want    error
		took    time.Duration
	}{
		{"stuck peer", readHeader, background, 1, errSendTimeout, sendLimit},
		{"earlier deadline", readHeader, func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Second)
		}, 1, context.DeadlineExceeded, time.Second},
		{"cancelled", readHeader, func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(2*time.Second, cancel)
			return ctx, cancel
		}, 1, context.Canceled, 2 * time.Second},
		{"slow peer", readSlowly(5 * time.Second), background, 1, nil, 45 * time.Second},
		{"writes that wait for each other", readSlowly(5 * time.Second), background, 3, nil, 125 * time.Second},
	} {
		for _, kind := range []string{"primary", "media", "cdn"} {
			t.Run(test.name+"/"+kind, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					pacer := newRedialPacer(&pipeResolver{serve: test.peer})
					dial := map[string]func(context.Context, int, dcs.List) (transport.Conn, error){
						"primary": pacer.Primary, "media": pacer.MediaOnly, "cdn": pacer.CDN,
					}[kind]
					conn, err := dial(context.Background(), 2, dcs.List{})
					if err != nil {
						t.Fatal(err)
					}
					defer conn.Close()
					ctx, cancel := test.context()
					defer cancel()
					started := time.Now()
					var sends sync.WaitGroup
					for range test.sends {
						sends.Go(func() {
							if err := conn.Send(ctx, filePart()); !errors.Is(err, test.want) {
								t.Errorf("send = %v, want %v", err, test.want)
							}
						})
					}
					sends.Wait()
					if took := time.Since(started); took != test.took {
						t.Errorf("send took %s, want %s", took, test.took)
					}
					if closed := conn.(*pacedConn).closed.Load(); closed != (test.want != nil) {
						t.Errorf("connection closed = %t", closed)
					}
					if err := conn.Send(context.Background(), &bin.Buffer{Buf: make([]byte, 8)}); test.want != nil && !errors.Is(err, pool.ErrConnDead) {
						t.Errorf("send after the failure = %v", err)
					}
				})
			})
		}
	}
}

func TestPacedConnFailedSendCountsForThePacer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pacer := newRedialPacer(&pipeResolver{serve: readHeader})
		conn, err := pacer.Primary(context.Background(), 2, dcs.List{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), redialInterval/2)
		defer cancel()
		if err := conn.Send(ctx, filePart()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		_ = conn.Close()
		if got := len(pacer.failed[2]); got != 1 {
			t.Errorf("ended connections seen = %d, want 1", got)
		}
	})
}

func TestPacedConnCloseEndsBlockedSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, err := newRedialPacer(&pipeResolver{serve: readHeader}).Primary(context.Background(), 2, dcs.List{})
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(time.Second, func() { _ = conn.Close() })
		started := time.Now()
		if err := conn.Send(context.Background(), filePart()); err == nil || time.Since(started) != time.Second {
			t.Errorf("send = %v after %s", err, time.Since(started))
		}
	})
}

// A cancelled request that never got to write must not cost the connection.
func TestPacedConnCancelledBeforeWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, err := newRedialPacer(&pipeResolver{serve: readSlowly(time.Second)}).Primary(context.Background(), 2, dcs.List{})
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		first := make(chan error, 1)
		go func() { first <- conn.Send(context.Background(), filePart()) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second/2)
		defer cancel()
		for range 2 {
			if err := conn.Send(ctx, filePart()); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("queued send = %v", err)
			}
		}
		if err := <-first; err != nil {
			t.Errorf("running send = %v", err)
		}
	})
}

// The buffers of a real socket take a part of the message.
func TestPacedConnStuckTCPPeer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	local, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	inner, err := transport.Intermediate.Handshake(local)
	if err != nil {
		t.Fatal(err)
	}
	const limit = 200 * time.Millisecond
	conn := &pacedConn{Conn: inner, ended: func() {}, limit: limit, writing: make(chan struct{}, 1)}
	started := time.Now()
	var sendErr error
	for sendErr == nil {
		started = time.Now()
		sendErr = conn.Send(context.Background(), filePart())
	}
	if took := time.Since(started); took < limit-10*time.Millisecond || took > 10*time.Second || !isTransientTelegramError(sendErr) {
		t.Errorf("send = %v after %s", sendErr, took)
	}
	if err := inner.Send(context.Background(), filePart()); !errors.Is(err, net.ErrClosed) {
		t.Errorf("connection is still open: %v", err)
	}
}

// engineConn is a pool connection on the real MTProto engine.
type engineConn struct {
	*mtproto.Conn
	ready chan struct{}
}

func (c engineConn) Run(ctx context.Context) error {
	return c.Conn.Run(ctx, func(ctx context.Context) error {
		close(c.ready)
		<-ctx.Done()
		return ctx.Err()
	})
}

func (c engineConn) Ready() <-chan struct{} { return c.ready }

func enginePool(resolver dcs.Resolver) *cancelSafePool {
	pacer := newRedialPacer(resolver)
	return newCancelSafePool(pool.NewDC(context.Background(), 2, func() pool.Conn {
		return engineConn{mtproto.New(func(ctx context.Context) (transport.Conn, error) {
			return pacer.Primary(ctx, 2, dcs.List{})
		}, mtproto.Options{Key: crypto.Key{1}.WithID(), CompressThreshold: -1}), make(chan struct{})}
	}, pool.DCOptions{MaxOpenConnections: 1}), 1, pacer)
}

func TestPooledUploadLeavesStuckConnection(t *testing.T) {
	part := &tg.UploadSaveBigFilePartRequest{Bytes: make([]byte, telegramUploadPart)}
	t.Run("repeated on another connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			arrived := make(chan struct{})
			safe := enginePool(&pipeResolver{serve: func(dial int32, peer net.Conn) {
				if readHeader(dial, peer); dial == 1 {
					return
				}
				if _, err := io.ReadFull(peer, make([]byte, telegramUploadPart)); err == nil {
					close(arrived)
				}
				_, _ = io.Copy(io.Discard, peer)
			}})
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			started := time.Now()
			go func() { done <- retryMiddleware{max: 1}.Handle(safe)(ctx, part, &tg.BoolBox{}) }()
			<-arrived
			if took := time.Since(started); took > sendLimit+time.Second {
				t.Errorf("part sent again after %s", took)
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Errorf("upload = %v", err)
			}
			_ = safe.Close()
		})
	})
	t.Run("cancelled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			safe := enginePool(&pipeResolver{serve: readHeader})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			started := time.Now()
			err := safe.Invoke(ctx, part, &tg.BoolBox{})
			if took := time.Since(started); took != time.Second || err == nil {
				t.Errorf("upload = %v after %s", err, took)
			}
			_ = safe.Close()
			if took := time.Since(started); took > 2*time.Second {
				t.Errorf("pool closed after %s", took)
			}
		})
	})
}
