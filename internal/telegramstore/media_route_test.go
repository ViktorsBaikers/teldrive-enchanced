package telegramstore

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/pool"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/transport"
)

// mediaSim is the API of PooledAPI for an account at home in DC 2, on fake
// pools. Regular pools answer with the number of their DC, media-only ones with
// ten times that number.
type mediaSim struct {
	t       *testing.T
	factory *Factory
	// dial opens a connection to the media-only addresses.
	dial func(ctx context.Context, dc int) error
	// refuse is the error of MediaOnly, if any.
	refuse func(dc int) error
	// answer replaces the answer of the media-only pools.
	answer func(ctx context.Context, conn *fakeConn, output bin.Decoder) error
	media  *fakeDC

	asked, opened, closed, dials atomic.Int32 // of media-only pools
	regular                      atomic.Int32 // getFile on a regular pool
	other                        atomic.Int32 // other requests on the home pool
}

func newMediaSim(t *testing.T, option bool) *mediaSim {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", DownloadMediaOnly: option, FloodWaitMaxWait: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return &mediaSim{t: t, factory: factory, media: &fakeDC{open: fakeOpenTime}}
}

func (s *mediaSim) serve(dc int) *testDCPool {
	return &testDCPool{InvokeFunc: func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		if _, ok := input.(*tg.UploadGetFileRequest); !ok {
			s.other.Add(1)
			return nil
		}
		s.regular.Add(1)
		output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: []byte{byte(dc)}}
		return nil
	}}
}

// mediaConn dials through the pacer like a connection of a real client.
type mediaConn struct {
	*fakeConn
	sim   *mediaSim
	pacer *redialPacer
	at    int
}

func (c mediaConn) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	dialCtx, stop := context.WithTimeout(ctx, c.sim.factory.config.DialTimeout)
	defer stop()
	conn, err := c.pacer.MediaOnly(dialCtx, c.at, dcs.List{})
	if err != nil {
		return err
	}
	defer conn.Close()
	return c.fakeConn.Run(ctx)
}

func (c mediaConn) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if c.lost.Err() != nil {
		return rpc.ErrEngineClosed
	}
	if err := input.Encode(&bin.Buffer{}); err != nil {
		return err
	}
	c.dc.sent.Add(1)
	if box, ok := output.(*tg.UploadFileBox); ok && c.sim.answer == nil {
		box.File = &tg.UploadFile{Bytes: []byte{byte(10 * c.at)}}
		return nil
	}
	if c.sim.answer != nil {
		return c.sim.answer(ctx, c.fakeConn, output)
	}
	return nil
}

type countedClose struct {
	telegram.CloseInvoker
	closed *atomic.Int32
}

func (c countedClose) Close() error { c.closed.Add(1); return c.CloseInvoker.Close() }

func (s *mediaSim) client(size int) (*tg.Client, func()) {
	s.t.Helper()
	pacer := newRedialPacer(mediaResolver{s})
	client := &recordingDCPoolClient{
		home: s.serve(2), homeDC: 2,
		openDC: func(_ context.Context, dc int, _ int64) (telegram.CloseInvoker, error) { return s.serve(dc), nil },
		openMedia: func(_ context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
			s.asked.Add(1)
			if s.refuse != nil {
				if err := s.refuse(dc); err != nil {
					return nil, err
				}
			}
			s.opened.Add(1)
			return countedClose{pool.NewDC(context.Background(), dc, func() pool.Conn {
				lost, kill := context.WithCancel(context.Background())
				conn := &fakeConn{dc: s.media, id: s.media.conns.Add(1), ready: make(chan struct{}), lost: lost, kill: kill}
				s.media.kills.Store(conn.id, kill)
				return mediaConn{conn, s, pacer, dc}
			}, pool.DCOptions{MaxOpenConnections: size}), &s.closed}, nil
		},
	}
	api, closePool, err := s.factory.pooledAPI(client, 42, size, pacer)
	if err != nil {
		s.t.Fatal(err)
	}
	return api, func() {
		if err := closePool(); err != nil {
			s.t.Error(err)
		}
	}
}

type mediaResolver struct{ sim *mediaSim }

func (r mediaResolver) Primary(context.Context, int, dcs.List) (transport.Conn, error) {
	return nil, errors.New("unexpected dial")
}
func (r mediaResolver) CDN(context.Context, int, dcs.List) (transport.Conn, error) {
	return nil, errors.New("unexpected dial")
}
func (r mediaResolver) MediaOnly(ctx context.Context, dc int, _ dcs.List) (transport.Conn, error) {
	r.sim.dials.Add(1)
	if r.sim.dial != nil {
		if err := r.sim.dial(ctx, dc); err != nil {
			return nil, err
		}
	}
	return nopConn{}, nil
}

// readFrom reads a chunk of a file in dc and returns who answered.
func readFrom(ctx context.Context, api *tg.Client, dc int) (byte, error) {
	result, err := api.UploadGetFile(withDocumentDC(ctx, dc), &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}})
	if err != nil {
		return 0, err
	}
	return result.(*tg.UploadFile).Bytes[0], nil
}

// expect reads a chunk of a file in dc and checks who answered after what time.
func (s *mediaSim) expect(api *tg.Client, dc int, want byte, after time.Duration) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), defaultTelegramReadTimeout)
	defer cancel()
	started := time.Now()
	if got, err := readFrom(ctx, api, dc); err != nil || got != want {
		s.t.Errorf("read of DC %d = %d, %v, want %d", dc, got, err, want)
	}
	if took := time.Since(started); took != after {
		s.t.Errorf("read of DC %d took %s, want %s", dc, took, after)
	}
}

func hangingDial(ctx context.Context, _ int) error { <-ctx.Done(); return ctx.Err() }

func refusedDial(context.Context, int) error { return errors.New("connection refused") }

func TestMediaRouteServesFiles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		before := metricSamples(t, "teldrive_telegram_")
		sim.expect(api, 2, 20, fakeOpenTime)
		sim.expect(api, 2, 20, 0)
		sim.expect(api, 4, 40, fakeOpenTime)
		sim.expect(api, 0, 20, 0) // of unknown DC: starts at home
		if _, err := api.HelpGetNearestDC(t.Context()); err != nil {
			t.Error(err)
		}
		sim.answer = func(_ context.Context, _ *fakeConn, output bin.Decoder) error {
			sim.answer = nil
			return tgerr.New(303, "FILE_MIGRATE_4")
		}
		sim.expect(api, 0, 40, 0)
		after := metricSamples(t, "teldrive_telegram_")
		for name, want := range map[string]float64{
			`teldrive_telegram_download_requests_total{route="media_only"}`:                   6,
			`teldrive_telegram_download_requests_total{route="regular"}`:                      0,
			`teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="ok"}`:      5,
			`teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="migrate"}`: 1,
			`teldrive_telegram_rpc_total{method="upload.getFile",outcome="ok"}`:               4,
			`teldrive_telegram_rpc_total{method="upload.getFile",outcome="migrate"}`:          1,
			`teldrive_telegram_rpc_attempts_total{method="help.getNearestDc",outcome="ok"}`:   1,
		} {
			if got := after[name] - before[name]; got != want {
				t.Errorf("%s = %v, want %v", name, got, want)
			}
		}
		if sim.regular.Load() != 0 || sim.other.Load() != 1 || sim.opened.Load() != 2 {
			t.Errorf("regular reads = %d, other requests at home = %d, media-only pools = %d", sim.regular.Load(), sim.other.Load(), sim.opened.Load())
		}
		closePool()
		if sim.closed.Load() != 2 {
			t.Errorf("closed media-only pools = %d, want 2", sim.closed.Load())
		}
	})
}

func TestMediaRouteOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, false)
		api, closePool := sim.client(4)
		defer closePool()
		sim.expect(api, 4, 2, 0) // the DC of the file is not used either
		if sim.asked.Load() != 0 {
			t.Error("media-only addresses were opened")
		}
	})
}

func TestMediaRouteWithoutAddresses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := captureLog(t)
		sim := newMediaSim(t, true)
		sim.refuse = func(dc int) error { return fmt.Errorf("%w: DC %d", telegram.ErrNoMediaOnly, dc) }
		for range 2 {
			api, closePool := sim.client(4)
			defer closePool()
			for range 5 {
				sim.expect(api, 2, 2, 0)
				sim.expect(api, 4, 4, 0)
			}
		}
		if got := sim.asked.Load(); got != 4 {
			t.Errorf("addresses asked %d times, want once per client and DC", got)
		}
		if got := strings.Count(log.String(), "media_only"); got != 2 || strings.Contains(log.String(), "WARN") {
			t.Errorf("log = %s", log)
		}
	})
}

func TestMediaRouteOpenError(t *testing.T) {
	for _, openErr := range []error{errors.New("transfer failed"), tgerr.New(400, "AUTH_BYTES_INVALID"), fmt.Errorf("transfer: %w: %w", rpc.ErrResultLost, context.Canceled)} {
		t.Run(openErr.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := captureLog(t)
				sim := newMediaSim(t, true)
				sim.refuse = func(int) error { return openErr }
				api, closePool := sim.client(4)
				defer closePool()
				for range 5 {
					sim.expect(api, 4, 4, 0)
				}
				time.Sleep(mediaRetry - time.Second)
				sim.expect(api, 4, 4, 0)
				if got := sim.asked.Load(); got != 1 {
					t.Errorf("opened %d times within %s", got, mediaRetry)
				}
				sim.refuse = nil
				time.Sleep(time.Second)
				sim.expect(api, 4, 4, 0) // does not wait for the new attempt
				time.Sleep(time.Second)
				sim.expect(api, 4, 40, 0)
				if got := sim.asked.Load(); got != 2 {
					t.Errorf("opened %d times", got)
				}
				if got := log.String(); strings.Count(got, "media_only_failed") != 1 || strings.Count(got, "media_only_restored") != 1 {
					t.Errorf("log = %s", got)
				}
			})
		})
	}
}

// A flood wait of the transfer reaches the reader, as for a regular pool.
func TestMediaRouteFloodWhileOpening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.refuse = func(int) error { return tgerr.New(420, "FLOOD_WAIT_30") }
		api, closePool := sim.client(4)
		defer closePool()
		if _, err := readFrom(t.Context(), api, 4); !tgerr.Is(err, "FLOOD_WAIT") {
			t.Errorf("read = %v", err)
		}
		if sim.regular.Load() != 0 || sim.asked.Load() > 2 {
			t.Errorf("regular reads = %d, attempts = %d", sim.regular.Load(), sim.asked.Load())
		}
		sim.refuse = nil
		time.Sleep(31 * time.Second)
		sim.expect(api, 4, 40, fakeOpenTime)
	})
}

// The first request for a file whose DC is known goes there without a redirect.
func TestMediaRouteUsesDCOfDocument(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		source := newRangeSource(api, cachedDocumentLocation{Location: &tg.InputDocumentFileLocation{}, DC: 4}, nil)
		got, err := source.fetch(t.Context(), &telegramRangeReader{attempts: 1, timeout: time.Minute}, telegramReadPlan{limit: 1, length: 1}, false)
		if err != nil || len(got) != 1 || got[0] != 40 || sim.asked.Load() != 1 {
			t.Errorf("fetch = %v, %v after opening %d DCs", got, err, sim.asked.Load())
		}
	})
}

func TestMediaRouteAnswersAreNoFailure(t *testing.T) {
	for _, answer := range []error{tgerr.New(420, "FLOOD_WAIT_30"), tgerr.New(400, "FILE_REFERENCE_EXPIRED"), tgerr.New(303, "FILE_MIGRATE_4")} {
		t.Run(answer.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(4)
				defer closePool()
				sim.answer = func(context.Context, *fakeConn, bin.Decoder) error { return answer }
				if _, err := readFrom(t.Context(), api, 2); !tgerr.Is(err, answer.(*tgerr.Error).Type) {
					t.Errorf("read = %v", err)
				}
				if tgerr.Is(answer, "FLOOD_WAIT") != sim.factory.DownloadFlooded(42) {
					t.Error("the flood gate of the account did not see the answer")
				}
				sim.answer = nil
				time.Sleep(31 * time.Second)
				sim.expect(api, 2, 20, 0)
				if sim.regular.Load() != 0 || sim.asked.Load() > 2 {
					t.Errorf("regular reads = %d, pools = %d", sim.regular.Load(), sim.asked.Load())
				}
			})
		})
	}
}

func TestMediaRouteOpensOnePool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.refuse = func(int) error { time.Sleep(time.Second); return nil }
		api, closePool := sim.client(4)
		defer closePool()
		var reads sync.WaitGroup
		for range 32 {
			reads.Go(func() {
				if got, err := readFrom(t.Context(), api, 2); err != nil || got != 20 {
					t.Errorf("read = %d, %v", got, err)
				}
			})
		}
		reads.Wait()
		if sim.asked.Load() != 1 || sim.media.conns.Load() != 4 {
			t.Errorf("pools = %d, connections = %d", sim.asked.Load(), sim.media.conns.Load())
		}
	})
}

func TestMediaRouteCloseWhileOpening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.dial = hangingDial
		api, closePool := sim.client(4)
		done := make(chan error, 1)
		go func() { _, err := readFrom(context.Background(), api, 2); done <- err }()
		time.Sleep(time.Second)
		started := time.Now()
		closePool()
		if took := time.Since(started); took != 0 || sim.closed.Load() != 1 {
			t.Errorf("close took %s, closed pools = %d", took, sim.closed.Load())
		}
		<-done
		if _, err := readFrom(context.Background(), api, 2); !errors.Is(err, errMigratingPoolClosed) {
			t.Errorf("read after close = %v", err)
		}
		if ok, again := sim.factory.mediaFailures.claim(2); !ok || again {
			t.Error("the close counts as a failure")
		}
	})
}

func TestMediaRouteDialFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		dial   func(context.Context, int) error
		silent bool // connections open, but do not get ready
		wait   time.Duration
		dials  int32
		shared bool // other clients do not try
	}{
		{"refused", refusedDial, false, 0, 2, true},
		{"no answer", hangingDial, false, mediaOpenLimit, 1, true},
		{"silent peer", nil, true, mediaOpenLimit, 1, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := captureLog(t)
				sim := newMediaSim(t, true)
				sim.dial = test.dial
				if test.silent {
					sim.media.open = 0
				}
				api, closePool := sim.client(4)
				defer closePool()
				before := metricSamples(t, "teldrive_telegram_rpc_attempts_total")
				sim.expect(api, 2, 2, test.wait)
				attempts := `teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="ok"}`
				if got := metricSamples(t, "teldrive_telegram_rpc_attempts_total")[attempts] - before[attempts]; got != 1 {
					t.Errorf("attempts = %v, want 1", got)
				}
				synctest.Wait()
				if got := sim.dials.Load(); got != test.dials || sim.closed.Load() != 1 {
					t.Errorf("dials = %d, closed pools = %d", got, sim.closed.Load())
				}
				other, closeOther := sim.client(4)
				defer closeOther()
				if test.shared {
					sim.expect(other, 2, 2, 0)
				}
				started := time.Now()
				for time.Since(started) < 4*mediaRetry-time.Minute { // no reader waits again
					sim.expect(api, 2, 2, 0)
					time.Sleep(time.Second)
				}
				if got := sim.opened.Load(); got != 4 {
					t.Errorf("pools opened = %d, want one per %s", got, mediaRetry)
				}
				if got := strings.Count(log.String(), "media_only_failed"); got != 1 {
					t.Errorf("log lines = %d: %s", got, log)
				}
				sim.dial, sim.media.open = nil, fakeOpenTime
				time.Sleep(mediaRetry)
				sim.expect(api, 2, 2, 0)
				time.Sleep(time.Second)
				sim.expect(api, 2, 20, 0)
			})
		})
	}
}

// Reads that end before the limit must not hide that the addresses are dead.
func TestMediaRouteFailsForImpatientReaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.dial = hangingDial
		api, closePool := sim.client(4)
		defer closePool()
		for range 2 {
			if err := getFileTimeout(api, 6*time.Second); !errors.Is(err, context.DeadlineExceeded) && err != nil {
				t.Errorf("read = %v", err)
			}
		}
		sim.expect(api, 2, 2, 0)
	})
}

func TestMediaRouteCancelledReaderIsNoFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		for range 2 { // while a connection opens
			if err := getFileTimeout(api, fakeOpenTime/3); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("read = %v", err)
			}
		}
		time.Sleep(2 * mediaOpenLimit)
		sim.expect(api, 2, 20, 0)
		if sim.regular.Load() != 0 || sim.asked.Load() != 1 {
			t.Errorf("regular reads = %d, pools = %d", sim.regular.Load(), sim.asked.Load())
		}
	})
}

func TestMediaRouteBusyPoolIsNoFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.answer = func(_ context.Context, _ *fakeConn, output bin.Decoder) error {
			time.Sleep(mediaOpenLimit + time.Second)
			output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: []byte{20}}
			return nil
		}
		api, closePool := sim.client(2)
		defer closePool()
		var reads sync.WaitGroup
		for range 6 {
			reads.Go(func() {
				if got, err := readFrom(t.Context(), api, 2); err != nil || got != 20 {
					t.Errorf("read = %d, %v", got, err)
				}
			})
		}
		reads.Wait()
		if sim.regular.Load() != 0 {
			t.Errorf("regular reads = %d", sim.regular.Load())
		}
	})
}

func TestMediaRouteFailsLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.answer = func(ctx context.Context, conn *fakeConn, output bin.Decoder) error {
			select {
			case <-conn.lost.Done():
				return fmt.Errorf("%w: %w", rpc.ErrResultLost, context.Canceled)
			case <-time.After(time.Second):
				output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: []byte{20}}
				return nil
			}
		}
		var reads sync.WaitGroup
		var first, second atomic.Int32
		for n := range 8 {
			reads.Go(func() {
				time.Sleep(time.Duration(n/4) * 3 * time.Second)
				got, err := readFrom(t.Context(), api, 2)
				if err != nil {
					t.Error(err)
				}
				if n < 4 {
					first.Add(int32(got))
				} else {
					second.Add(int32(got))
				}
			})
		}
		// A media server ended the connections: the requests go out again.
		time.Sleep(fakeOpenTime + 100*time.Millisecond)
		sim.media.killAll()
		time.Sleep(2 * time.Second)
		if first.Load() != 4*20 {
			t.Errorf("answers after lost connections = %d", first.Load())
		}
		// Then the addresses get unreachable.
		sim.dial = refusedDial
		time.Sleep(time.Second)
		sim.media.killAll()
		reads.Wait()
		if second.Load() != 4*2 {
			t.Errorf("answers after the failure = %d", second.Load())
		}
	})
}

// A resolver that cannot reach the addresses must not stop the reads.
func TestMediaRouteResolvers(t *testing.T) {
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusBadGateway) }))
	defer refusing.Close()
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	go func() {
		for {
			conn, err := silent.Accept()
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, conn) }()
		}
	}()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	closedPort := closed.Addr().(*net.TCPAddr).Port
	ipv4 := tg.DCOption{ID: 2, IPAddress: "127.0.0.1", Port: closedPort, MediaOnly: true}
	secret := hex.EncodeToString(make([]byte, 16))
	for _, test := range []struct {
		name   string
		config FactoryConfig
		option tg.DCOption
	}{
		{"direct", FactoryConfig{}, ipv4},
		{"only IPv6", FactoryConfig{}, tg.DCOption{ID: 2, IPAddress: "::1", Port: closedPort, Ipv6: true, MediaOnly: true}},
		{"HTTP proxy", FactoryConfig{Proxy: refusing.URL}, ipv4},
		{"SOCKS", FactoryConfig{Proxy: "socks5://" + closed.Addr().String()}, ipv4},
		{"MTProxy", FactoryConfig{MTProxyAddress: closed.Addr().String(), MTProxySecret: secret}, ipv4},
		{"silent SOCKS", FactoryConfig{Proxy: "socks5://" + silent.Addr().String(), DialTimeout: 200 * time.Millisecond}, ipv4},
		{"silent MTProxy", FactoryConfig{MTProxyAddress: silent.Addr().String(), MTProxySecret: secret, DialTimeout: 200 * time.Millisecond}, ipv4},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.config.AppID, test.config.AppHash, test.config.DownloadMediaOnly = 1, "test", true
			factory, err := NewFactory(test.config)
			if err != nil {
				t.Fatal(err)
			}
			sim := newMediaSim(t, true)
			sim.factory, sim.media.open = factory, 0
			sim.dial = func(ctx context.Context, dc int) error {
				conn, err := factory.resolver.MediaOnly(ctx, dc, dcs.List{Options: []tg.DCOption{test.option}})
				if err == nil {
					conn.Close()
				}
				return err
			}
			api, closePool := sim.client(2)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if got, err := readFrom(ctx, api, 2); err != nil || got != 2 {
				t.Errorf("read = %d, %v", got, err)
			}
			closePool()
		})
	}
}
