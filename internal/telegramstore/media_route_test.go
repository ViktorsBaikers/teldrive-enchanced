package telegramstore

import (
	"cmp"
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
	// probed, if set, answers the media-only reads instead.
	probed func(ctx context.Context, conn *fakeConn, read *tg.UploadGetFileRequest) error
	// account is 42 if not set.
	account int64
	// before, if set, runs before a regular pool answers a getFile.
	before func(ctx context.Context) error
	// refuseRegular is the error of DC, if any.
	refuseRegular error
	// transfer, if set, is the authorization transfer that opens a pool.
	transfer func(ctx context.Context) error

	asked, opened, closed, dials atomic.Int32 // of media-only pools
	regular                      atomic.Int32 // getFile on a regular pool
	other                        atomic.Int32 // other requests on the home pool
	published                    atomic.Int32 // sendMedia on the home pool

	mu    sync.Mutex
	parts map[int][]byte         // of a file, as they arrived
	saves map[string]map[int]int // how often each part arrived, by route
	// loses, if set, tells whether the connection ends before the answer to this copy of a
	// part, which has arrived over the media-only addresses.
	loses func(part, copies int) bool

	sent   atomic.Pointer[func()] // tells the watch that the link has taken bytes
	saving atomic.Int32           // parts of small files on the regular addresses
}

// save stores the file part of an encoded upload request.
func (s *mediaSim) save(route string, request *bin.Buffer, output bin.Decoder) error {
	var part tg.UploadSaveBigFilePartRequest
	if id, _ := request.PeekID(); id == tg.UploadSaveFilePartRequestTypeID {
		var small tg.UploadSaveFilePartRequest
		if err := small.Decode(request); err != nil {
			return err
		}
		part.FilePart, part.Bytes = small.FilePart, small.Bytes
	} else if err := part.Decode(request); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.parts == nil {
		s.parts, s.saves = make(map[int][]byte), map[string]map[int]int{"media_only": {}, "regular": {}}
	}
	s.parts[part.FilePart] = part.Bytes
	s.saves[route][part.FilePart]++
	if route == "media_only" && s.loses != nil && s.loses(part.FilePart, s.saves[route][part.FilePart]) {
		return fmt.Errorf("%w: %w", rpc.ErrResultLost, context.Canceled)
	}
	output.(*tg.BoolBox).Bool = &tg.BoolTrue{}
	return nil
}

func newMediaSim(t *testing.T, option bool) *mediaSim {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", DownloadMediaOnly: option, UploadMediaOnly: option, FloodWaitMaxWait: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return &mediaSim{t: t, factory: factory, media: &fakeDC{open: fakeOpenTime}}
}

func (s *mediaSim) content() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	var content []byte
	for part := range len(s.parts) {
		content = append(content, s.parts[part]...)
	}
	return content
}

type regularPool struct{ telegram.InvokeFunc }

func (regularPool) Close() error { return nil }

func (s *mediaSim) serve(dc int) regularPool {
	return regularPool{func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		var request bin.Buffer
		if err := input.Encode(&request); err != nil {
			return err
		}
		switch input.(*pooledCall).input.(type) {
		case *tg.UploadSaveFilePartRequest:
			if s.saving.Add(1) > 1 {
				s.t.Error("two parts of a small file at a time on the regular addresses")
			}
			defer s.saving.Add(-1)
			time.Sleep(2 * fakeOpenTime)
			return s.save("regular", &request, output)
		case *tg.UploadSaveBigFilePartRequest:
			return s.save("regular", &request, output)
		case *tg.ChannelsGetChannelsRequest:
			return b2Reply(output, &tg.MessagesChats{Chats: []tg.ChatClass{b2Channel(202)}})
		case *tg.MessagesSendMediaRequest:
			s.published.Add(1)
			return b2Reply(output, b2Updates(202, 8, int64(len(s.content()))))
		}
		if _, ok := output.(*fileAnswer); !ok {
			s.other.Add(1)
			return nil
		}
		s.regular.Add(1)
		if s.before != nil {
			if err := s.before(ctx); err != nil {
				return err
			}
		}
		answerFile(output, &tg.UploadFile{Bytes: []byte{byte(dc)}})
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
	defer c.kill()
	if c.dc.open > 0 {
		answered := time.AfterFunc(c.dc.open-time.Nanosecond, func() { _ = conn.Recv(ctx, nil) })
		defer answered.Stop()
	}
	return c.fakeConn.Run(ctx)
}

func (c mediaConn) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if c.lost.Err() != nil {
		return rpc.ErrEngineClosed
	}
	var request bin.Buffer
	if err := input.Encode(&request); err != nil {
		return err
	}
	c.dc.sent.Add(1)
	if _, ok := output.(*tg.BoolBox); ok {
		if c.sim.answer != nil {
			if err := c.sim.answer(ctx, c.fakeConn, output); err != nil {
				return err
			}
		}
		return c.sim.save("media_only", &request, output)
	}
	if _, ok := output.(*fileAnswer); ok && c.sim.answer == nil {
		if c.sim.probed != nil {
			var read tg.UploadGetFileRequest
			if err := read.Decode(&request); err != nil {
				return err
			}
			if err := c.sim.probed(ctx, c.fakeConn, &read); err != nil {
				return err
			}
		}
		answerFile(output, &tg.UploadFile{Bytes: []byte{byte(10 * c.at)}})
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

type answeringConn struct{ nopConn }

func (answeringConn) Recv(context.Context, *bin.Buffer) error { return nil }

func (s *mediaSim) client(size int) (*tg.Client, func()) {
	s.t.Helper()
	pacer := newRedialPacer(mediaResolver{s})
	client := &recordingDCPoolClient{
		home: s.serve(2), homeDC: 2,
		openDC: func(ctx context.Context, dc int, _ int64) (telegram.CloseInvoker, error) {
			if s.refuseRegular != nil {
				return nil, s.refuseRegular
			}
			if s.transfer != nil {
				if err := s.factory.authTransferHandler(42)(ctx, nil, s.transfer); err != nil {
					return nil, err
				}
			}
			return s.serve(dc), nil
		},
		openMedia: func(ctx context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
			s.asked.Add(1)
			if s.transfer != nil {
				if err := s.factory.authTransferHandler(42)(ctx, nil, s.transfer); err != nil {
					return nil, err
				}
			}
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
	api, closePool, err := s.factory.pooledAPI(client, cmp.Or(s.account, 42), size, pacer)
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
	if sent, ok := ctx.Value(bytesSentKey{}).(func()); ok {
		r.sim.sent.Store(&sent)
	}
	r.sim.dials.Add(1)
	if r.sim.dial != nil {
		if err := r.sim.dial(ctx, dc); err != nil {
			return nil, err
		}
	}
	return answeringConn{}, nil
}

// readFrom reads a chunk of a file in dc and returns who answered.
func readFrom(ctx context.Context, api *tg.Client, dc int) (byte, error) {
	return readPart(ctx, api, dc, telegramReadChunk)
}

func readPart(ctx context.Context, api *tg.Client, dc, limit int) (byte, error) {
	result, err := api.UploadGetFile(withDocumentDC(ctx, dc), &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Limit: limit})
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

// Telegram never answers the authorization export of the first opening. It holds
// the transfer lock of the account, which the regular addresses need as well.
func TestMediaRouteOpeningWithoutAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var transfers atomic.Int32
		sim.transfer = func(ctx context.Context) error {
			if transfers.Add(1) == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}
		api, closePool := sim.client(4)
		defer closePool()
		started, failed := time.Now(), 0
		for {
			ctx, cancel := context.WithTimeout(t.Context(), defaultTelegramReadTimeout)
			got, err := readFrom(ctx, api, 4)
			cancel()
			if err == nil {
				if got != 4 {
					t.Errorf("read = %d, want 4", got)
				}
				break
			}
			if failed++; failed > 3 {
				t.Fatalf("%d reads failed within %s: %v", failed, time.Since(started), err)
			}
		}
		if took := time.Since(started); took > mediaPoolLimit+time.Second {
			t.Errorf("first answer after %s", took)
		}
		time.Sleep(mediaRetry)
		sim.expect(api, 4, 4, 0) // starts the next opening
		time.Sleep(time.Second)
		sim.expect(api, 4, 40, 0)
	})
}

func TestMediaRouteProbeWithoutAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.refuse = func(int) error { return errors.New("transfer failed") }
		api, closePool := sim.client(4)
		defer closePool()
		sim.expect(api, 4, 4, 0)
		sim.refuse = nil
		sim.answer = func(ctx context.Context, _ *fakeConn, _ bin.Decoder) error { <-ctx.Done(); return ctx.Err() }
		time.Sleep(mediaRetry)
		sim.expect(api, 4, 4, 0)
		time.Sleep(mediaPoolLimit - time.Second)
		if sim.opened.Load() != 1 || sim.closed.Load() != 0 {
			t.Errorf("pools = %d, closed = %d before the limit", sim.opened.Load(), sim.closed.Load())
		}
		time.Sleep(time.Second)
		if synctest.Wait(); sim.closed.Load() != 1 {
			t.Error("the pool without an answer to its probe stays open")
		}
		sim.answer = nil
		time.Sleep(mediaRetry)
		sim.expect(api, 4, 4, 0)
		time.Sleep(time.Second)
		sim.expect(api, 4, 40, 0)
	})
}

func TestMediaRouteSlowOpening(t *testing.T) {
	for _, took := range []time.Duration{8 * time.Second, 45 * time.Second} {
		t.Run(took.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				sim.media.open = 8 * time.Second
				sim.transfer = func(ctx context.Context) error { return sleepContext(ctx, took) }
				api, closePool := sim.client(4)
				defer closePool()
				if got, err := readFrom(t.Context(), api, 4); err != nil {
					t.Errorf("read = %d, %v", got, err)
				}
				time.Sleep(10 * time.Second)
				sim.expect(api, 4, 40, 0)
				time.Sleep(2 * mediaPoolLimit) // the limit does not end an open pool
				sim.expect(api, 4, 40, 0)
				if sim.asked.Load() != 1 || sim.closed.Load() != 0 {
					t.Errorf("openings = %d, closed = %d", sim.asked.Load(), sim.closed.Load())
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
		got, err := source.fetch(t.Context(), &telegramRangeReader{attempts: 1, timeout: time.Minute}, telegramReadPlan{limit: 1, length: 1}, nil)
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
		sim.refuse = func(int) error { time.Sleep(mediaAnswerLimit / 2); return nil }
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
	}{
		{"refused", refusedDial, false, 0, 2},
		{"no answer", hangingDial, false, mediaAnswerLimit, 3},
		{"silent peer", nil, true, mediaAnswerLimit, 3},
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
				before := metricSamples(t, "teldrive_telegram_rpc_attempts_total")
				sim.expect(api, 2, 2, test.wait)
				attempts := `teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="ok"}`
				if got := metricSamples(t, "teldrive_telegram_rpc_attempts_total")[attempts] - before[attempts]; got != 1 {
					t.Errorf("attempts = %v, want 1", got)
				}
				if test.wait > 0 {
					sim.expect(api, 2, 2, test.wait)
					sim.expect(api, 2, 2, test.wait) // three of them do not end the route: the limit of the dial does
					time.Sleep(mediaOpenLimit - 3*test.wait)
				}
				synctest.Wait()
				if got := sim.dials.Load(); got != test.dials || sim.closed.Load() != 1 {
					t.Errorf("dials = %d, closed pools = %d", got, sim.closed.Load())
				}
				closePool() // the other accounts know of the failure also after this client ends
				api, closePool = sim.client(4)
				defer closePool()
				sim.expect(api, 2, 2, 0)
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
		started := time.Now()
		for time.Since(started) < mediaOpenLimit-time.Second {
			if err := getFileTimeout(api, mediaAnswerLimit/2); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("read = %v", err)
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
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

// Requests that wait long for a busy connection use the regular addresses, but
// do not end the route.
func TestMediaRouteBusyPoolIsNoFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(2)
		defer closePool()
		sim.warm(api, 2)
		sim.answer = answerAfter(700 * time.Millisecond)
		var reads sync.WaitGroup
		for range 10 {
			reads.Go(func() {
				if _, err := readFrom(t.Context(), api, 2); err != nil {
					t.Error(err)
				}
			})
		}
		reads.Wait()
		synctest.Wait()
		if sim.regular.Load() < mediaSilentRequests || sim.closed.Load() != 0 {
			t.Errorf("regular reads = %d, closed pools = %d", sim.regular.Load(), sim.closed.Load())
		}
	})
}

// warm reads until the usual answer time of the route is known to be short.
func (s *mediaSim) warm(api *tg.Client, dc int) {
	s.t.Helper()
	s.expect(api, dc, byte(10*dc), fakeOpenTime)
	for range 7 {
		s.expect(api, dc, byte(10*dc), 0)
	}
}

func answerAfter(d time.Duration) func(context.Context, *fakeConn, bin.Decoder) error {
	return func(_ context.Context, _ *fakeConn, output bin.Decoder) error {
		time.Sleep(d)
		answerFile(output, &tg.UploadFile{Bytes: []byte{20}})
		return nil
	}
}

// silentConn keeps a request until the connection is lost, also a cancelled
// one: gotd waits for the answer to its cancel.
func silentConn(_ context.Context, conn *fakeConn, _ bin.Decoder) error {
	<-conn.lost.Done()
	return fmt.Errorf("%w: %w", rpc.ErrResultLost, context.Canceled)
}

// Without any answer yet, connections that are silent together cost 1 s once.
func TestMediaRouteSilentFromTheStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.answer = silentConn
		api, closePool := sim.client(4)
		defer closePool()
		var reads sync.WaitGroup
		for n := range 4 {
			reads.Go(func() {
				time.Sleep(time.Duration(n) * 100 * time.Millisecond)
				started := time.Now()
				got, err := readFrom(t.Context(), api, 2)
				if took := time.Since(started); err != nil || got != 2 || took > mediaAnswerLimit {
					t.Errorf("read = %d, %v after %s", got, err, took)
				}
			})
		}
		reads.Wait()
		if synctest.Wait(); sim.closed.Load() != 1 {
			t.Error("the route did not end")
		}
	})
}

// hangingRegular keeps a regular pool from answering until the request ends.
func hangingRegular(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }

func TestMediaRouteSilentConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := captureLog(t)
		sim := newMediaSim(t, true)
		api, closePool := sim.client(2)
		defer closePool()
		sim.warm(api, 2)
		sim.answer = silentConn
		before := metricSamples(t, "teldrive_telegram_")
		// The first two requests keep both connections, the third gets none.
		for _, wait := range []time.Duration{mediaAnswerLimit, mediaSuspectLimit, mediaSuspectLimit} {
			sim.expect(api, 2, 2, wait)
		}
		synctest.Wait()
		if sim.closed.Load() != 1 {
			t.Error("the route did not fail after three requests")
		}
		sim.expect(api, 2, 2, 0)
		after := metricSamples(t, "teldrive_telegram_")
		for name, want := range map[string]float64{
			`teldrive_telegram_download_requests_total{route="media_only"}`:              3,
			`teldrive_telegram_download_requests_total{route="regular"}`:                 4,
			`teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="ok"}`: 4,
			`teldrive_telegram_rpc_total{method="upload.getFile",outcome="ok"}`:          4,
		} {
			if got := after[name] - before[name]; got != want {
				t.Errorf("%s = %v, want %v", name, got, want)
			}
		}
		sim.answer = nil
		other, closeOther := sim.client(2)
		defer closeOther()
		sim.expect(other, 2, 20, fakeOpenTime) // only this client failed
		time.Sleep(8 * time.Second)
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Second)
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)
		if got := strings.Count(log.String(), "media_only_failed"); got != 1 {
			t.Errorf("log = %s", log)
		}
	})
}

func TestMediaRouteAnswerResetsSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(8)
		defer closePool()
		for range 3 {
			sim.answer = nil
			sim.expect(api, 2, 20, fakeOpenTime)
			sim.answer = silentConn
			for range 2 {
				if got, err := readFrom(t.Context(), api, 2); err != nil || got != 2 {
					t.Errorf("read = %d, %v", got, err)
				}
			}
			sim.media.killAll()
			synctest.Wait()
		}
		if sim.opened.Load() != 1 || sim.closed.Load() != 0 {
			t.Errorf("pools = %d, closed = %d", sim.opened.Load(), sim.closed.Load())
		}
	})
}

func TestMediaRouteSecondRequest(t *testing.T) {
	failing := func(err error) func(context.Context) error { return func(context.Context) error { return err } }
	flood := tgerr.New(420, "FLOOD_WAIT_30")
	for _, test := range []struct {
		name    string
		dc      int
		media   func(context.Context, *fakeConn, bin.Decoder) error
		before  func(context.Context) error
		refuse  error
		want    byte
		took    time.Duration
		seconds int32 // regular requests for two reads
	}{
		{"regular first", 2, answerAfter(3 * time.Second), nil, nil, 2, mediaAnswerLimit, 2},
		{"media first", 2, answerAfter(3 * time.Second), hangingRegular, nil, 20, 3 * time.Second, 2},
		{"error", 2, answerAfter(3 * time.Second), failing(tgerr.New(500, "INTERNAL")), nil, 20, 3 * time.Second, 2},
		{"flood wait", 2, answerAfter(3 * time.Second), failing(flood), nil, 20, 3 * time.Second, 1},
		{"no pool", 4, answerAfter(3 * time.Second), nil, errors.New("transfer failed"), 20, 3 * time.Second, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(4)
				defer closePool()
				sim.warm(api, test.dc)
				sim.answer, sim.before, sim.refuseRegular = test.media, test.before, test.refuse
				for range 2 {
					sim.answer = test.media
					sim.expect(api, test.dc, test.want, test.took)
					time.Sleep(4 * time.Second) // the other one ends too
					synctest.Wait()
					sim.answer = nil
					sim.expect(api, test.dc, byte(10*test.dc), 0) // ends the suspicion
				}
				sim.answer = test.media
				if sim.regular.Load() != test.seconds || sim.factory.DownloadFlooded(42) {
					t.Errorf("second requests = %d, want %d, flooded = %t", sim.regular.Load(), test.seconds, sim.factory.DownloadFlooded(42))
				}
				time.Sleep(30 * time.Second)
				synctest.Wait()
				sim.before, sim.refuseRegular = nil, nil
				sim.expect(api, test.dc, byte(test.dc), mediaAnswerLimit)
			})
		})
	}
}

// The account must wait after a flood of the media-only addresses, also when the
// second request gets the chunk or both fail.
func TestMediaRouteFloodInARace(t *testing.T) {
	for _, test := range []struct {
		name    string
		media   time.Duration // until the flood
		regular error         // after 2.5 s
	}{
		{"flood first", 3 * time.Second, nil},
		{"flood last", 4 * time.Second, nil},
		{"both fail", 3 * time.Second, tgerr.New(500, "INTERNAL")},
	} {
		t.Run(test.name, func(t *testing.T) {
			log := captureLog(t)
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(4)
				defer closePool()
				sim.warm(api, 2)
				var flooded time.Time
				sim.answer = func(context.Context, *fakeConn, bin.Decoder) error {
					time.Sleep(test.media)
					flooded = time.Now()
					return tgerr.New(420, "FLOOD_WAIT_30")
				}
				sim.before = func(context.Context) error { time.Sleep(2500 * time.Millisecond); return test.regular }
				got, err := readFrom(t.Context(), api, 2)
				if test.regular == nil && (err != nil || got != 2) || test.regular != nil && !tgerr.Is(err, "FLOOD_WAIT") {
					t.Errorf("read = %d, %v", got, err)
				}
				time.Sleep(time.Second)
				synctest.Wait()
				sim.answer, sim.before = nil, nil
				media, regular := sim.media.sent.Load(), sim.regular.Load()
				if _, err := readFrom(t.Context(), api, 2); !tgerr.Is(err, "FLOOD_WAIT") {
					t.Errorf("read during the flood wait = %v", err)
				}
				if sim.media.sent.Load() != media || sim.regular.Load() != regular {
					t.Error("a request was sent during the flood wait")
				}
				time.Sleep(time.Until(flooded.Add(30 * time.Second)))
				sim.expect(api, 2, 20, 0)
				if n := strings.Count(log.String(), "telegram.flood_wait"); n != 1 {
					t.Errorf("%d log records of one flood", n)
				}
			})
		})
	}
}

// An answer that comes back to the gate after its wait has passed starts no second one.
func TestMediaRouteFloodIsWaitedOutOnce(t *testing.T) {
	log := captureLog(t)
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		flood := func(context.Context, *fakeConn, bin.Decoder) error {
			time.Sleep(3 * time.Second)
			return tgerr.New(420, "FLOOD_WAIT_2")
		}
		sim.answer = flood
		sim.before = func(context.Context) error { time.Sleep(5 * time.Second); return tgerr.New(500, "INTERNAL") }
		if _, err := readFrom(t.Context(), api, 2); !tgerr.Is(err, "FLOOD_WAIT") {
			t.Errorf("read = %v", err)
		}
		sim.answer, sim.before = nil, nil
		sim.expect(api, 2, 20, 0)
		if n := strings.Count(log.String(), "telegram.flood_wait"); n != 1 {
			t.Errorf("%d log records of one flood", n)
		}
		sim.answer, sim.before = flood, hangingRegular
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		_, _ = readFrom(ctx, api, 2)
		if n := strings.Count(log.String(), "telegram.flood_wait"); n != 2 || !sim.factory.DownloadFlooded(42) {
			t.Errorf("a new flood of the same length does not count, %d log records", n)
		}
	})
}

// A request whose connection ended is not sent again while the account must wait.
func TestMediaRouteResendsAskTheFloodGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sent := sim.media.sent.Load()
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error {
			sim.factory.floodGate(42).Note(tg.UploadGetFileRequestTypeID, 30*time.Second)
			return rpc.ErrResultLost
		}
		_, _ = readFrom(t.Context(), api, 2)
		if n := sim.media.sent.Load() - sent; n != 1 {
			t.Errorf("sent %d times", n)
		}
	})
}

// The rate of the bot counts what Telegram gets, not what the reader asked for.
func TestMediaRouteCountsEachSendInTheRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		gate := sim.factory.floodGate(42)
		gate.rate = 1
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error { return rpc.ErrResultLost }
		_, _ = readFrom(t.Context(), api, 2)
		if gate.spent != mediaResends+1 {
			t.Errorf("counted %v of %d sends", gate.spent, mediaResends+1)
		}
		time.Sleep(time.Minute)
		sim.answer = answerAfter(3 * time.Second)
		sim.expect(api, 2, 2, mediaAnswerLimit)
		if gate.pause() == 0 { // the first has been made up for
			t.Error("the second request is not counted")
		}
	})
}

func TestMediaRouteCountsTimeoutsNotCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(8)
		defer closePool()
		sim.expect(api, 2, 20, fakeOpenTime)
		sim.answer, sim.before = silentConn, hangingRegular
		for range 5 {
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(3*time.Second, cancel)
			started := time.Now()
			if _, err := readFrom(ctx, api, 2); !errors.Is(err, context.Canceled) || time.Since(started) != 3*time.Second {
				t.Errorf("read = %v after %s", err, time.Since(started))
			}
		}
		if synctest.Wait(); sim.closed.Load() != 0 {
			t.Fatal("cancelled readers ended the route")
		}
		for range mediaSilentRequests {
			if err := getFileTimeout(api, 3*time.Second); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("read = %v", err)
			}
		}
		if synctest.Wait(); sim.closed.Load() != 1 {
			t.Error("requests without any answer did not end the route")
		}
	})
}

func TestMediaRouteCloseWithSilentRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		sim.expect(api, 2, 20, fakeOpenTime)
		sim.answer, sim.before = silentConn, hangingRegular
		done := make(chan error, 1)
		go func() { _, err := readFrom(context.Background(), api, 2); done <- err }()
		time.Sleep(mediaAnswerLimit + time.Second)
		started := time.Now()
		closePool()
		if took := time.Since(started); took != 0 {
			t.Errorf("close took %s", took)
		}
		if err := <-done; !errors.Is(err, errMigratingPoolClosed) {
			t.Errorf("read = %v", err)
		}
	})
}

func TestMediaRouteCloseSendsNothingMore(t *testing.T) {
	for name, wait := range map[string]time.Duration{"first request": time.Millisecond, "waiting for a turn": mediaAnswerLimit + time.Second} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(8)
				sim.warm(api, 2)
				sim.answer, sim.before = silentConn, hangingRegular
				var reads sync.WaitGroup
				for range 2 * mediaSecondRequests {
					reads.Go(func() {
						if _, err := readFrom(context.Background(), api, 2); !errors.Is(err, errMigratingPoolClosed) {
							t.Errorf("read = %v", err)
						}
					})
				}
				time.Sleep(wait)
				synctest.Wait()
				sent := sim.regular.Load()
				closePool()
				reads.Wait()
				if got := sim.regular.Load() - sent; got != 0 {
					t.Errorf("%d requests to the regular pool during the close", got)
				}
			})
		})
	}
}

// A connection that got ready after its limit works like any other.
func TestMediaWatchCountsLateConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var failures []error
		watch := &mediaWatch{limit: mediaOpenLimit, dials: map[*mediaDial]struct{}{}, fail: func(err error) { failures = append(failures, err) }}
		defer watch.stop()
		connect := func() *watchedConn {
			dial := watch.dialing()
			watch.dialed(t.Context(), dial, nil)
			return &watchedConn{Conn: answeringConn{}, watch: watch, dial: dial}
		}
		answer := func(conn *watchedConn) { _ = conn.Recv(t.Context(), nil); watch.ready() }
		first, slow := connect(), connect()
		answer(first)
		time.Sleep(mediaOpenLimit + time.Second)
		answer(slow)
		_ = first.Close()
		connect() // hangs
		time.Sleep(mediaOpenLimit + time.Second)
		if synctest.Wait(); len(failures) != 0 {
			t.Errorf("the route ended although a connection works: %v", failures)
		}
		_ = slow.Close()
		connect()
		time.Sleep(mediaOpenLimit + time.Second)
		if synctest.Wait(); len(failures) != 1 {
			t.Errorf("failures without a connection = %v, want 1", failures)
		}
	})
}

func TestMediaRoutePanicReachesCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error { panic("decode") }
		defer func() {
			if cause := recover(); !strings.Contains(fmt.Sprint(cause), "decode") {
				t.Errorf("recovered %v", cause)
			}
		}()
		_, _ = readFrom(t.Context(), api, 2)
	})
}

// A long flood wait of the transfer to one DC does not stop reads of another.
func TestMediaRouteTransferFloodIsNotForReads(t *testing.T) {
	flood := tgerr.New(420, "FLOOD_WAIT_3600")
	for name, media := range map[string]error{"media-only": flood, "regular": telegram.ErrNoMediaOnly} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				sim.refuseRegular = flood
				sim.refuse = func(dc int) error {
					if dc == 4 {
						return media
					}
					return nil
				}
				api, closePool := sim.client(4)
				defer closePool()
				if _, err := readFrom(t.Context(), api, 4); !tgerr.Is(err, "FLOOD_WAIT") {
					t.Errorf("read of DC 4 = %v", err)
				}
				if sim.factory.DownloadFlooded(42) {
					t.Error("the flood wait of the transfer counts for getFile")
				}
				sim.expect(api, 2, 20, fakeOpenTime)
			})
		})
	}
}

// A hanging dial ends the route only when no connection got ready since then.
func TestMediaRouteHangingDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var dials atomic.Int32
		sim.dial = func(ctx context.Context, dc int) error {
			if dials.Add(1) == 1 {
				return nil
			}
			return hangingDial(ctx, dc)
		}
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.answer = answerAfter(10 * time.Millisecond)
		var reads sync.WaitGroup
		for range 4 {
			reads.Go(func() {
				if _, err := readFrom(t.Context(), api, 2); err != nil {
					t.Error(err)
				}
			})
		}
		reads.Wait()
		// The dials end while the only connection is busy, and start again.
		time.Sleep(sim.factory.config.DialTimeout - mediaAnswerLimit - time.Second)
		sim.answer = answerAfter(3 * time.Second)
		if _, err := readFrom(t.Context(), api, 2); err != nil {
			t.Error(err)
		}
		time.Sleep(3 * sim.factory.config.DialTimeout)
		synctest.Wait()
		sim.answer = nil
		sim.expect(api, 2, 20, 0)
		if sim.closed.Load() != 0 {
			t.Fatal("the hanging dials ended the route of a working connection")
		}
		for range 8 {
			sim.expect(api, 2, 20, 0)
		}
		sim.media.killAll()
		synctest.Wait()
		started := time.Now()
		sim.expect(api, 2, 2, mediaAnswerLimit)
		for sim.closed.Load() == 0 && time.Since(started) < time.Minute {
			time.Sleep(time.Second)
			synctest.Wait()
		}
		if took := time.Since(started); took > mediaOpenLimit {
			t.Errorf("the route ended after %s without a connection", took)
		}
		if ok, _ := sim.factory.mediaFailures.claim(2); ok {
			t.Error("the failure is not shared")
		}
	})
}

// A connection that got ready after the dial began shows that the addresses
// work, also when it has ended before the limit.
func TestMediaRouteHangingDialAfterLostConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var dials atomic.Int32
		sim.dial = func(ctx context.Context, dc int) error {
			if dials.Add(1) == 1 {
				return hangingDial(ctx, dc)
			}
			return nil
		}
		api, closePool := sim.client(2)
		defer closePool()
		var reads sync.WaitGroup
		for range 2 {
			reads.Go(func() { _, _ = readFrom(t.Context(), api, 2) })
		}
		reads.Wait()
		sim.media.killAll()
		time.Sleep(mediaOpenLimit)
		if synctest.Wait(); sim.closed.Load() != 0 {
			t.Error("the hanging dial ended the route")
		}
	})
}

// slowLink gives all transfers the same share of its speed. As on a real link,
// the answer to a cancelled request still uses it.
type slowLink struct {
	mu        sync.Mutex
	transfers map[chan struct{}]float64 // bytes left
}

func (l *slowLink) run(ctx context.Context, bytesPerSecond func() float64) {
	const step = 10 * time.Millisecond
	for ticker := time.NewTicker(step); ; {
		select {
		case <-ctx.Done():
			ticker.Stop()
			return
		case <-ticker.C:
		}
		l.mu.Lock()
		share := bytesPerSecond() * step.Seconds() / float64(max(1, len(l.transfers)))
		for done, left := range l.transfers {
			if l.transfers[done] = left - share; left <= share {
				delete(l.transfers, done)
				close(done)
			}
		}
		l.mu.Unlock()
	}
}

func (l *slowLink) transferChunk() {
	done := make(chan struct{})
	l.mu.Lock()
	l.transfers[done] = telegramReadChunk
	l.mu.Unlock()
	<-done
}

func TestMediaRouteOnSlowLink(t *testing.T) {
	const chunks, warmup, length = 16, 10 * time.Second, 60 * time.Second
	for _, test := range []struct {
		first, speed float64 // MiB/s; the first one for 10 s
		settle       time.Duration
	}{
		{4, 4, 0}, {7.5, 7.5, 0}, {8, 8, 0}, {12, 12, 0},
		// Requests are sent twice when the speed drops. That must end.
		{40, 4, 10 * time.Second}, {40, 3, 20 * time.Second}, {40, 2, 30 * time.Second}, {2, 2, 20 * time.Second},
	} {
		for _, accounts := range []int{1, 4} {
			t.Run(fmt.Sprintf("%v then %v MiB/s, %d accounts", test.first, test.speed, accounts), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					link := &slowLink{transfers: make(map[chan struct{}]float64)}
					linkCtx, stopLink := context.WithCancel(t.Context())
					defer stopLink()
					started := time.Now()
					go link.run(linkCtx, func() float64 {
						if time.Since(started) < warmup {
							return test.first * (1 << 20)
						}
						return test.speed * (1 << 20)
					})
					sim := newMediaSim(t, true)
					sim.answer = func(_ context.Context, _ *fakeConn, output bin.Decoder) error {
						link.transferChunk()
						answerFile(output, &tg.UploadFile{Bytes: []byte{20}})
						return nil
					}
					sim.before = func(context.Context) error { link.transferChunk(); return nil }
					var useful atomic.Int32
					var reads sync.WaitGroup
					from := warmup + test.settle
					if accounts == 4 && test.first == 40 && test.speed == 2 {
						from += 30 * time.Second // second requests that gave their turn back add up
					}
					for range accounts {
						api, closePool := sim.client(4)
						defer closePool()
						for range chunks / accounts {
							reads.Go(func() {
								for time.Since(started) < from+length {
									ctx, cancel := context.WithTimeout(t.Context(), defaultTelegramReadTimeout)
									_, err := readFrom(ctx, api, 2)
									cancel()
									if err != nil {
										t.Error(err)
									}
									if at := time.Since(started); at > from && at <= from+length {
										useful.Add(1)
									}
								}
							})
						}
					}
					reads.Wait()
					if got := float64(useful.Load()) / length.Seconds(); got < 0.9*test.speed {
						t.Errorf("useful speed = %.1f MiB/s of %v, second requests = %d", got, test.speed, sim.regular.Load())
					}
					if sim.opened.Load() != int32(accounts) {
						t.Errorf("pools = %d", sim.opened.Load())
					}
				})
			})
		}
	}
}

// readInOrder reads like a stream: a chunk that is late holds up the window. It
// returns the times between the chunks.
func readInOrder(t *testing.T, api *tg.Client, chunks, parallel int) []time.Duration {
	done := make([]chan struct{}, chunks)
	gaps := make([]time.Duration, chunks)
	last := time.Now()
	for n, next := 0, 0; n < chunks; n++ {
		for ; next < min(chunks, n+parallel); next++ {
			read := make(chan struct{})
			done[next] = read
			go func() {
				defer close(read)
				if _, err := readFrom(t.Context(), api, 2); err != nil {
					t.Error(err)
				}
			}()
		}
		<-done[n]
		gaps[n], last = time.Since(last), time.Now()
	}
	return gaps
}

// The case seen live: two of four connections are silent for 6 s. A connection
// that takes new requests again meets the reader each time.
func TestMediaRoutePaysOnceForSilentConnections(t *testing.T) {
	for _, test := range []struct {
		name  string
		held  bool
		total time.Duration // 4.17 s and 6.98 s with a fixed limit of 2 s
	}{
		{"cancelled requests keep the connection", true, 3500 * time.Millisecond},
		{"cancelled requests free it", false, 6500 * time.Millisecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const answer = 70 * time.Millisecond
				sim := newMediaSim(t, true)
				sim.before = func(context.Context) error { time.Sleep(answer); return nil }
				sim.answer = answerAfter(answer)
				api, closePool := sim.client(4)
				defer closePool()
				readInOrder(t, api, 16, 4)
				silence := time.Now().Add(6 * time.Second)
				sim.answer = func(ctx context.Context, conn *fakeConn, output bin.Decoder) error {
					if conn.id > 2 {
						return answerAfter(answer)(ctx, conn, output)
					}
					over := time.After(max(0, time.Until(silence)))
					if test.held {
						<-over
						return answerAfter(answer)(ctx, conn, output)
					}
					select {
					case <-over:
					case <-ctx.Done():
						return ctx.Err()
					}
					return answerAfter(answer)(ctx, conn, output)
				}
				started := time.Now()
				gaps := readInOrder(t, api, 64, 4)
				total := time.Since(started)
				var long, short int
				for _, gap := range gaps {
					switch {
					case gap > mediaAnswerLimit+2*answer:
						t.Errorf("gap of %s", gap)
					case gap > mediaSuspectLimit+2*answer:
						long++
					case gap > 2*answer:
						short++
					}
				}
				t.Logf("total %s, gaps near 1 s: %d, near 300 ms: %d, second requests: %d", total, long, short, sim.regular.Load())
				if long > 1 || total > test.total || sim.opened.Load() != 1 {
					t.Errorf("total = %s, long gaps = %d, pools = %d", total, long, sim.opened.Load())
				}
			})
		})
	}
}

// Small requests answer sooner, which says nothing about the time of a chunk.
func TestMediaRouteSmallRequestsDoNotCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.answer = answerAfter(900 * time.Millisecond)
		for range mediaAnswerTimes {
			if _, err := readFrom(t.Context(), api, 2); err != nil {
				t.Error(err)
			}
		}
		sim.answer = answerAfter(100 * time.Millisecond)
		for range 2 * mediaAnswerTimes {
			if _, err := readPart(t.Context(), api, 2, telegramFirstRead); err != nil {
				t.Error(err)
			}
		}
		sim.answer = answerAfter(2500 * time.Millisecond)
		sim.expect(api, 2, 20, 2500*time.Millisecond)
		if sim.regular.Load() != 0 {
			t.Error("a chunk was requested twice")
		}
	})
}

// On a slow link, second requests must not take over.
func TestMediaRouteBoundsSecondRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var running, most atomic.Int32
		sim.before = func(context.Context) error {
			most.Store(max(most.Load(), running.Add(1)))
			time.Sleep(time.Second)
			running.Add(-1)
			return nil
		}
		api, closePool := sim.client(8)
		defer closePool()
		sim.warm(api, 2)
		sim.answer = silentConn
		var reads sync.WaitGroup
		for range mediaSilentRequests {
			reads.Go(func() {
				if _, err := readFrom(t.Context(), api, 2); err != nil {
					t.Error(err)
				}
			})
		}
		reads.Wait()
		if most.Load() != mediaSecondRequests {
			t.Errorf("second requests at a time = %d, want %d", most.Load(), mediaSecondRequests)
		}
	})
}

// gotd keeps a sent request on a silent connection for up to a minute, also
// after its reader has gone. The others need the turn sooner.
func TestMediaRouteHangingSecondRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var seconds atomic.Int32
		sim.before = func(context.Context) error {
			if seconds.Add(1) == 1 {
				time.Sleep(time.Minute)
				return context.Canceled
			}
			time.Sleep(70 * time.Millisecond)
			return nil
		}
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.answer = silentConn
		source := newRangeSource(api, cachedDocumentLocation{Location: &tg.InputDocumentFileLocation{}, DC: 2}, nil)
		reader := &telegramRangeReader{attempts: defaultTelegramReadAttempts, timeout: defaultTelegramReadTimeout}
		started := time.Now()
		var reads sync.WaitGroup
		for range 4 {
			reads.Go(func() {
				for time.Since(started) < 10*time.Second {
					if _, err := source.fetch(t.Context(), reader, telegramReadPlan{limit: telegramReadChunk, length: 1}, nil); err != nil {
						t.Error(err)
					}
				}
			})
		}
		time.Sleep(2500 * time.Millisecond)
		if synctest.Wait(); sim.closed.Load() != 1 {
			t.Error("the route did not end")
		}
		reads.Wait()
	})
}

// A chunk that waits for its turn must not end with its first request.
func TestMediaRouteFailsWhileWaitingForTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.before = func(context.Context) error { time.Sleep(800 * time.Millisecond); return nil }
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error {
			time.Sleep(mediaAnswerLimit + 100*time.Millisecond)
			return errors.New("broken connection")
		}
		var reads sync.WaitGroup
		for range 2 {
			reads.Go(func() {
				if got, err := readFrom(t.Context(), api, 2); err != nil || got != 2 {
					t.Errorf("read = %d, %v", got, err)
				}
			})
		}
		reads.Wait()
	})
}

// The time until the first connection is ready says nothing about its answers.
func TestMediaRouteSlowStart(t *testing.T) {
	for _, test := range []struct{ open, first time.Duration }{
		{900 * time.Millisecond, 300 * time.Millisecond},
		{300 * time.Millisecond, 900 * time.Millisecond},
		{1200 * time.Millisecond, 100 * time.Millisecond},
		{3 * time.Second, 500 * time.Millisecond},
	} {
		for _, readers := range []int{1, 4, 16} {
			t.Run(fmt.Sprintf("%s and %s, %d readers", test.open, test.first, readers), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					sim := newMediaSim(t, true)
					sim.media.open = test.open
					sim.before = func(context.Context) error { time.Sleep(30 * time.Millisecond); return nil }
					var used sync.Map
					sim.answer = func(ctx context.Context, conn *fakeConn, output bin.Decoder) error {
						took := 70 * time.Millisecond
						if _, again := used.LoadOrStore(conn.id, true); !again {
							took = test.first
						}
						return answerAfter(took)(ctx, conn, output)
					}
					api, closePool := sim.client(4)
					defer closePool()
					started := time.Now()
					var reads sync.WaitGroup
					for range readers {
						reads.Go(func() {
							for time.Since(started) < 10*time.Second {
								if _, err := readFrom(t.Context(), api, 2); err != nil {
									t.Error(err)
								}
							}
						})
					}
					reads.Wait()
					if synctest.Wait(); sim.closed.Load() != 0 {
						t.Error("the route ended")
					}
				})
			})
		}
	}
}

func TestMediaRouteSecondRequestFollowsAnswerTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(8)
		defer closePool()
		silent := func(after time.Duration) {
			t.Helper()
			sim.answer, sim.before = silentConn, nil
			sim.expect(api, 2, 2, after)
			sim.media.killAll()
			time.Sleep(time.Second)
			synctest.Wait()
		}
		read := func(times int, took time.Duration) {
			sim.answer = answerAfter(took)
			sim.before = func(context.Context) error { time.Sleep(took); return nil } // the same link
			for range times {
				if _, err := readFrom(t.Context(), api, 2); err != nil {
					t.Error(err)
				}
			}
			time.Sleep(2 * took) // the cancelled requests end too
			synctest.Wait()
		}
		// Slow from the first answer on: only the first read needs both requests.
		read(8, 2500*time.Millisecond)
		if got := sim.regular.Load(); got != 1 {
			t.Errorf("second requests = %d, want 1", got)
		}
		silent(7500 * time.Millisecond)
		read(8, time.Millisecond)
		silent(mediaAnswerLimit)
		read(8, 5*time.Second)
		silent(mediaOpenLimit) // no later than half of a read attempt
		read(8, 5*time.Second)
		sim.answer, sim.before = silentConn, nil
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		started := time.Now()
		if _, err := readFrom(ctx, api, 2); err != nil || time.Since(started) != 2500*time.Millisecond {
			t.Errorf("read with a short limit = %v after %s", err, time.Since(started))
		}
	})
}

// A route that never answered does not make its requests wait longer.
func TestMediaRouteSilentForOneReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.answer = silentConn
		api, closePool := sim.client(4)
		defer closePool()
		// The first one started before a connection was ready, so that it does not count.
		for range 1 + mediaSilentRequests {
			sim.expect(api, 2, 2, mediaAnswerLimit)
		}
		synctest.Wait()
		sim.expect(api, 2, 2, 0)
	})
}

// A request learns from the answers to others while it waits.
func TestMediaRouteLearnsWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.answer = func(ctx context.Context, conn *fakeConn, output bin.Decoder) error {
			return answerAfter(time.Duration(conn.id)*600*time.Millisecond)(ctx, conn, output)
		}
		api, closePool := sim.client(2)
		defer closePool()
		var reads sync.WaitGroup
		for range 2 {
			reads.Go(func() {
				if got, err := readFrom(t.Context(), api, 2); err != nil || got != 20 {
					t.Errorf("read = %d, %v", got, err)
				}
			})
		}
		reads.Wait()
		if sim.regular.Load() != 0 {
			t.Error("the slower answer was requested twice")
		}
	})
}

// One silent connection among quick ones delays no read for much more than 1 s.
func TestMediaRouteOneSilentConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.answer = func(ctx context.Context, conn *fakeConn, output bin.Decoder) error {
			if conn.id == 1 {
				select {
				case <-ctx.Done():
					time.Sleep(15 * time.Second) // gotd waits for the answer to the cancel
					return ctx.Err()
				case <-conn.lost.Done():
					return rpc.ErrEngineClosed
				}
			}
			return answerAfter(50*time.Millisecond)(ctx, conn, output)
		}
		api, closePool := sim.client(4)
		defer closePool()
		started := time.Now()
		var reads sync.WaitGroup
		for range 4 {
			reads.Go(func() {
				for time.Since(started) < time.Minute {
					began := time.Now()
					if _, err := readFrom(t.Context(), api, 2); err != nil {
						t.Error(err)
					}
					if took := time.Since(began); took > mediaAnswerLimit+100*time.Millisecond {
						t.Errorf("read took %s", took)
					}
				}
			})
		}
		reads.Wait()
		if sim.opened.Load() != 1 || sim.regular.Load() == 0 {
			t.Errorf("pools = %d, second requests = %d", sim.opened.Load(), sim.regular.Load())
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
			case <-time.After(mediaAnswerLimit / 2):
				answerFile(output, &tg.UploadFile{Bytes: []byte{20}})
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
