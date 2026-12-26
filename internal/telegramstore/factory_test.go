package telegramstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/clock"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/jackc/pgx/v5"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/metrics"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/testutil/fakedb"
)

func TestFactoryNTPIsOptInAndShared(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			calls := 0
			corrected := &fixedTelegramClock{Clock: clock.System, now: time.Now().Add(time.Hour)}
			factory, err := newFactory(FactoryConfig{
				AppID: 1, AppHash: "test", NTP: enabled, NTPServer: "time.example.org",
			}, func(hosts ...string) (clock.Clock, error) {
				calls++
				if len(hosts) != 1 || hosts[0] != "time.example.org" {
					t.Fatalf("NTP hosts = %v", hosts)
				}
				return corrected, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if enabled {
				if factory.clock != corrected || !factory.clock.Now().Equal(corrected.now) {
					t.Fatal("factory did not retain the NTP-corrected clock")
				}
			} else if factory.clock != clock.System {
				t.Fatal("disabled NTP must use the system clock")
			}
			for range 2 {
				if _, err := factory.New(new(session.StorageMemory)); err != nil {
					t.Fatal(err)
				}
				if _, err := factory.NewForAccount(new(session.StorageMemory), 42, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			wantCalls := 0
			if enabled {
				wantCalls = 1
			}
			if calls != wantCalls {
				t.Fatalf("NTP queries = %d, want %d", calls, wantCalls)
			}
		})
	}
}

func TestReadOnlyDatabaseSessionStorageSkipsUpdates(t *testing.T) {
	t.Parallel()
	storage := &databaseSessionStorage{readOnly: true}
	if err := storage.StoreSession(context.Background(), []byte("rotated-session")); err != nil {
		t.Fatalf("read-only StoreSession() error = %v", err)
	}
	if err := (&databaseSessionStorage{}).StoreSession(context.Background(), []byte("rotated-session")); !errors.Is(err, ErrTelegramConfiguration) {
		t.Fatalf("non-read-only StoreSession() error = %v, want configuration error", err)
	}
}

type fixedTelegramClock struct {
	clock.Clock
	now time.Time
}

func (c *fixedTelegramClock) Now() time.Time { return c.now }

// The session in the database ends on its date. That needs the same answer as a login that Telegram has ended.
func TestExpiredSessionIsALostLogin(t *testing.T) {
	db := &fakedb.Tx{Answer: func(string, []any) any { return pgx.ErrNoRows }}
	provider := &DatabaseClientProvider{queries: sqlcgen.New(db), cipher: new(secureblob.Cipher), factory: new(Factory)}
	err := ClientRunner{Provider: provider}.Run(t.Context(), 7, OperationManage, func(context.Context, *tg.Client) error { return nil })
	if lost, ok := errors.AsType[*LoginLostError](err); !ok || lost.UserID != 7 || !errors.Is(err, ErrSignedOut) {
		t.Errorf("error = %v, want the lost login of user 7", err)
	}
	if attrs := fmt.Sprint(logging.ErrorAttrs(err)); !strings.Contains(attrs, "error_reason="+ErrSignedOut.Error()) {
		t.Errorf("the log says %s", attrs)
	}
	db.Answer = func(string, []any) any { return errors.New("no database") }
	if _, err := provider.Client(t.Context(), 7, OperationManage); err == nil || errors.Is(err, ErrSignedOut) {
		t.Errorf("a fault of the database is reported as %v", err)
	}
}

func TestFactoryNTPDefaultServerAndFailure(t *testing.T) {
	t.Parallel()
	wantErr := errors.New("NTP unreachable")
	factory, err := newFactory(FactoryConfig{AppID: 1, AppHash: "test", NTP: true}, func(hosts ...string) (clock.Clock, error) {
		if len(hosts) != 1 || hosts[0] != "pool.ntp.org" {
			t.Fatalf("default NTP hosts = %v", hosts)
		}
		return nil, wantErr
	})
	if factory != nil || !errors.Is(err, wantErr) {
		t.Fatalf("factory = %v, error = %v; want NTP failure", factory, err)
	}
}

func TestFactoryRateLimitsEachTelegramAccountSeparately(t *testing.T) {
	t.Parallel()
	factory, err := NewFactory(FactoryConfig{
		AppID: 1, AppHash: "test", RateLimit: true, RateInterval: time.Hour, RateBurst: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Each call wraps a new invoker, like a new request-scoped client or pool.
	invoke := func(accountID int64) error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		return factory.wrapInvoker(accountID, nopInvoker{}).Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFile{})
	}

	if err := invoke(101); err != nil {
		t.Fatalf("first request for bot 101 = %v", err)
	}
	if err := invoke(101); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second client for bot 101 = %v, want shared budget exhausted", err)
	}
	if err := invoke(102); err != nil {
		t.Fatalf("bot 102 throttled by bot 101: %v", err)
	}
	for range 2 {
		if err := invoke(0); err != nil {
			t.Fatalf("unbound client shared a budget: %v", err)
		}
	}
}

type recordingDCPoolClient struct {
	home     telegram.CloseInvoker
	poolSize int64
	openDC   func(context.Context, int, int64) (telegram.CloseInvoker, error)
	homeDC   int
	// openMedia is nil when no DC has media-only addresses.
	openMedia func(context.Context, int, int64) (telegram.CloseInvoker, error)
}

func (c *recordingDCPoolClient) Pool(size int64) (telegram.CloseInvoker, error) {
	c.poolSize = size
	return c.home, nil
}

func (c *recordingDCPoolClient) DC(ctx context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
	return c.openDC(ctx, dc, size)
}

func (c *recordingDCPoolClient) MediaOnly(ctx context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
	if c.openMedia == nil {
		return nil, fmt.Errorf("%w: DC %d", telegram.ErrNoMediaOnly, dc)
	}
	return c.openMedia(ctx, dc, size)
}

func (c *recordingDCPoolClient) Config() tg.Config { return tg.Config{ThisDC: c.homeDC} }

func TestFactoryPooledMigrationRetainsConnectionCountAndReusesDCs(t *testing.T) {
	for _, redirect := range []string{"FILE_MIGRATE", "STATS_MIGRATE"} {
		t.Run(redirect, func(t *testing.T) {
			factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test"})
			if err != nil {
				t.Fatal(err)
			}
			ctx := WithClientID(context.Background(), 42)
			homeCalls := 0
			home := &testDCPool{InvokeFunc: func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
				homeCalls++
				dc := input.(*tg.UploadGetFileRequest).Location.(*tg.InputDocumentFileLocation).ID
				if dc != 1 {
					return tgerr.New(303, fmt.Sprintf("%s_%d", redirect, dc))
				}
				answerFile(output, &tg.UploadFile{Bytes: []byte{1}})
				return nil
			}}
			targets := make(map[int]*testDCPool)
			client := &recordingDCPoolClient{home: home, openDC: func(gotCtx context.Context, dc int, size int64) (telegram.CloseInvoker, error) {
				if gotCtx != ctx || size != 8 {
					t.Errorf("DC %d opened with wrong context or connection count %d", dc, size)
				}
				if targets[dc] != nil {
					t.Errorf("DC %d pool opened more than once", dc)
				}
				pool := &testDCPool{InvokeFunc: func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
					if id := input.(*tg.UploadGetFileRequest).Location.(*tg.InputDocumentFileLocation).ID; id != int64(dc) {
						t.Errorf("request for file DC %d sent to DC %d", id, dc)
					}
					answerFile(output, &tg.UploadFile{Bytes: []byte{byte(dc)}})
					return nil
				}}
				targets[dc] = pool
				return pool, nil
			}}
			api, closePool, err := factory.pooledAPI(client, 42, 8, newRedialPacer(nil))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := closePool(); err != nil {
					t.Error(err)
				}
			})
			for _, dc := range []int64{4, 1, 2, 4, 1, 2} {
				result, err := api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{ID: dc}})
				if err != nil {
					t.Fatal(err)
				}
				if got := result.(*tg.UploadFile).Bytes; len(got) != 1 || got[0] != byte(dc) {
					t.Fatalf("incorrect file bytes from DC %d", dc)
				}
			}
			if client.poolSize != 8 || homeCalls != 6 || len(targets) != 2 {
				t.Fatalf("home pool size=%d home calls=%d target pools=%d", client.poolSize, homeCalls, len(targets))
			}
			if err := closePool(); err != nil {
				t.Fatal(err)
			}
			if home.closes.Load() != 1 || targets[2].closes.Load() != 1 || targets[4].closes.Load() != 1 {
				t.Fatal("home and target pools must all close exactly once")
			}
		})
	}
}

func scrapeMetrics(t *testing.T) string {
	t.Helper()
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	return response.Body.String()
}

func metricSamples(t *testing.T, prefix string) map[string]float64 {
	t.Helper()
	samples := make(map[string]float64)
	for line := range strings.Lines(scrapeMetrics(t)) {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		name, raw, _ := strings.Cut(strings.TrimSpace(line), " ")
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			t.Fatal(err)
		}
		samples[name] = value
	}
	return samples
}

func TestTelegramRPCMetricsCountOutcomes(t *testing.T) {
	flood, premium := tgerr.New(420, "FLOOD_WAIT_1"), tgerr.New(420, "FLOOD_PREMIUM_WAIT_1")
	redirect, transient := tgerr.New(303, "FILE_MIGRATE_4"), tgerr.New(500, "RPC_CALL_FAIL")
	for _, test := range []struct {
		name    string
		home    []error // replies in order, the last one repeats
		target  error   // reply of DC 4 in the pool
		client  string
		pool    string
		minimum time.Duration
		// attempts by outcome; poolAttempts nil means the same as clientAttempts
		clientAttempts, poolAttempts map[string]float64
	}{
		{name: "ok", home: []error{nil}, client: "ok", pool: "ok", clientAttempts: map[string]float64{"ok": 1}},
		{name: "flood wait", home: []error{flood}, client: "flood_wait", pool: "flood_wait", clientAttempts: map[string]float64{"flood_wait": 2}},
		{name: "premium flood wait", home: []error{premium}, client: "flood_wait", pool: "flood_wait", clientAttempts: map[string]float64{"flood_wait": 2}},
		{name: "flood wait then ok", home: []error{flood, nil}, client: "ok", pool: "ok", minimum: 20 * time.Millisecond, clientAttempts: map[string]float64{"flood_wait": 1, "ok": 1}},
		{name: "retry then ok", home: []error{transient, nil}, client: "ok", pool: "ok", clientAttempts: map[string]float64{"error": 1, "ok": 1}},
		{name: "migrate", home: []error{redirect}, client: "migrate", pool: "migrate", clientAttempts: map[string]float64{"migrate": 1}, poolAttempts: map[string]float64{"migrate": 1, "ok": 1}},
		{name: "migrate then flood wait", home: []error{redirect}, target: flood, client: "migrate", pool: "flood_wait", clientAttempts: map[string]float64{"migrate": 1}, poolAttempts: map[string]float64{"migrate": 1, "flood_wait": 2}},
		{name: "migrate then error", home: []error{redirect}, target: errors.New("x"), client: "migrate", pool: "error", clientAttempts: map[string]float64{"migrate": 1}, poolAttempts: map[string]float64{"migrate": 1, "error": 1}},
		{name: "canceled", home: []error{context.Canceled}, client: "canceled", pool: "canceled", clientAttempts: map[string]float64{"canceled": 1}},
		{name: "lost result", home: []error{lostResult}, client: "error", pool: "error", clientAttempts: map[string]float64{"error": 2}},
		{name: "lost result then ok", home: []error{lostResult, nil}, client: "ok", pool: "ok", clientAttempts: map[string]float64{"error": 1, "ok": 1}},
		{name: "error", home: []error{errors.New("x")}, client: "error", pool: "error", clientAttempts: map[string]float64{"error": 1}},
	} {
		for _, path := range []string{"client", "pool"} {
			t.Run(test.name+"/"+path, func(t *testing.T) {
				factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", MaxRetries: 1, FloodWaitMaxRetries: 1})
				if err != nil {
					t.Fatal(err)
				}
				factory.floodClock = newFakeFloodClock().clock()
				advance := factory.floodClock.sleep
				factory.floodClock.sleep = func(ctx context.Context, d time.Duration) error {
					time.Sleep(20 * time.Millisecond)
					return advance(ctx, d)
				}
				calls := 0
				home := &testDCPool{InvokeFunc: func(context.Context, bin.Encoder, bin.Decoder) error {
					calls++
					return test.home[min(calls, len(test.home))-1]
				}}
				var invoker tg.Invoker = observeRPCs.Handle(factory.wrapInvoker(1, home))
				want, wantAttempts := test.client, test.clientAttempts
				if path == "pool" {
					want = test.pool
					if test.poolAttempts != nil {
						wantAttempts = test.poolAttempts
					}
					api, closePool, err := factory.pooledAPI(&recordingDCPoolClient{home: home, openDC: func(context.Context, int, int64) (telegram.CloseInvoker, error) {
						return &testDCPool{InvokeFunc: func(context.Context, bin.Encoder, bin.Decoder) error { return test.target }}, nil
					}}, 1, 2, newRedialPacer(nil))
					if err != nil {
						t.Fatal(err)
					}
					defer closePool()
					invoker = api.Invoker()
				}
				before := metricSamples(t, "teldrive_telegram_rpc_")
				_ = invoker.Invoke(context.Background(), &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
				after := metricSamples(t, "teldrive_telegram_rpc_")
				for _, outcome := range []string{"ok", "flood_wait", "migrate", "canceled", "error"} {
					wantCount := 0.0
					if outcome == want {
						wantCount = 1
					}
					key := `teldrive_telegram_rpc_total{method="upload.getFile",outcome="` + outcome + `"}`
					if got := after[key] - before[key]; got != wantCount {
						t.Errorf("%s samples = %v, want %v", outcome, got, wantCount)
					}
					key = `teldrive_telegram_rpc_attempts_total{method="upload.getFile",outcome="` + outcome + `"}`
					if got := after[key] - before[key]; got != wantAttempts[outcome] {
						t.Errorf("%s attempts = %v, want %v", outcome, got, wantAttempts[outcome])
					}
				}
				const duration = `teldrive_telegram_rpc_duration_seconds`
				if got := after[duration+`_count{method="upload.getFile"}`] - before[duration+`_count{method="upload.getFile"}`]; got != 1 {
					t.Errorf("duration samples = %v, want 1", got)
				}
				if got := after[duration+`_sum{method="upload.getFile"}`] - before[duration+`_sum{method="upload.getFile"}`]; got < test.minimum.Seconds()*0.99 {
					t.Errorf("duration = %vs, want the flood-gate wait of at least %s", got, test.minimum)
				}
			})
		}
	}
}

func TestTelegramRPCMetricsSkipUnsentAttempts(t *testing.T) {
	const attempts = "teldrive_telegram_rpc_attempts_total"
	total := func() (sum float64) {
		for _, value := range metricSamples(t, attempts) {
			sum += value
		}
		return sum
	}
	factory, err := NewFactory(FactoryConfig{
		AppID: 1, AppHash: "test", FloodWaitMaxWait: time.Second,
		RateLimit: true, RateInterval: time.Hour, RateBurst: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	factory.floodGate(1).Note(tg.UploadGetFileRequestTypeID, time.Hour)
	const flooded = `teldrive_telegram_rpc_total{method="upload.getFile",outcome="flood_wait"}`
	before, floodedBefore := total(), metricSamples(t, flooded)[flooded]
	err = observeRPCs.Handle(factory.wrapInvoker(1, nopInvoker{})).Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
	if !tgerr.Is(err, "FLOOD_WAIT") || total() != before || metricSamples(t, flooded)[flooded]-floodedBefore != 1 {
		t.Fatalf("gate fast-fail: err=%v attempts=%v, want one flood_wait request and no attempt", err, total()-before)
	}
	limited := factory.wrapInvoker(2, nopInvoker{})
	if err := limited.Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{}); err != nil {
		t.Fatal(err)
	}
	if err := limited.Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{}); err == nil {
		t.Fatal("second request passed an exhausted rate limit")
	}
	if got := total() - before; got != 1 {
		t.Fatalf("attempts = %v, want only the request the rate limiter let through", got)
	}
}

func TestTelegramRPCMetricsCoverFactoryClients(t *testing.T) {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the flood gate rejects the request before any network access
	bound, err := factory.NewForAccount(&session.StorageMemory{}, 1, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	unbound, err := factory.New(&session.StorageMemory{})
	if err != nil {
		t.Fatal(err)
	}
	const key = `teldrive_telegram_rpc_total{method="upload.getFile",outcome="canceled"}`
	for name, client := range map[string]*telegram.Client{"account": bound, "unbound": unbound} {
		before := metricSamples(t, key)[key]
		if _, err := client.API().UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}}); !errors.Is(err, context.Canceled) {
			t.Fatalf("%s client: %v", name, err)
		}
		if got := metricSamples(t, key)[key] - before; got != 1 {
			t.Fatalf("%s client samples = %v, want 1", name, got)
		}
	}
}

func TestTelegramRPCMetricsHaveNoIDs(t *testing.T) {
	const channelID, messageID, documentID, fileName = 7700112233, 88002211, 9900334455, "private-holiday.mkv"
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	api, closePool, err := factory.pooledAPI(&recordingDCPoolClient{home: &testDCPool{InvokeFunc: func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		if _, ok := input.(*tg.ChannelsGetMessagesRequest); ok {
			return fmt.Errorf("channel %d message %d file %s", channelID, messageID, fileName)
		}
		answerFile(output, &tg.UploadFile{Bytes: make([]byte, input.(*tg.UploadGetFileRequest).Limit)})
		return nil
	}}}, channelID, 2, newRedialPacer(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer closePool()
	_, _ = api.ChannelsGetMessages(context.Background(), &tg.ChannelsGetMessagesRequest{
		Channel: &tg.InputChannel{ChannelID: channelID}, ID: []tg.InputMessageClass{&tg.InputMessageID{ID: messageID}},
	})
	const downloaded = "teldrive_telegram_download_bytes_total"
	before := metricSamples(t, downloaded)[downloaded]
	reader := &telegramRangeReader{buffers: make(chan *telegramRangeBuffer, 1), parallel: 1, attempts: 1, timeout: time.Second}
	if err := reader.fill(context.Background(), api, &tg.InputDocumentFileLocation{ID: documentID}, 0, 1000, nil); err != nil {
		t.Fatal(err)
	}
	limit := planTelegramReads(0, 1000, 1)[0].limit
	if got := metricSamples(t, downloaded)[downloaded] - before; got != float64(limit) {
		t.Fatalf("download bytes = %v, want the %d received from Telegram", got, limit)
	}
	body := scrapeMetrics(t)
	if !strings.Contains(body, `teldrive_telegram_rpc_total{method="channels.getMessages",outcome="error"}`) {
		t.Fatal("channels.getMessages is not counted")
	}
	for _, private := range []string{strconv.Itoa(channelID), strconv.Itoa(messageID), strconv.Itoa(documentID), fileName} {
		if strings.Contains(body, private) {
			t.Errorf("metrics expose %q", private)
		}
	}
}

func TestFactoryProxyErrorHidesPassword(t *testing.T) {
	for _, address := range []string{"socks5://user:pl%nted@proxy.example:1080", "socks5://user:planted@proxy.example:port"} {
		if _, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", Proxy: address}); !errors.Is(err, ErrTelegramConfiguration) || strings.Contains(err.Error(), "nted") {
			t.Errorf("NewFactory() = %v, want an error without the password", err)
		}
	}
}

func TestSessionLimitIsLoggedOncePerValue(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	factory := &Factory{}
	limited := tg.Config{ThisDC: 4}
	limited.SetTmpSessions(3)
	for _, config := range []tg.Config{{ThisDC: 2}, limited, {ThisDC: 2}, limited} {
		factory.logSessionLimit(config)
	}
	got := out.String()
	if strings.Count(got, "\n") != 2 || !strings.Contains(got, "tmp_sessions=0 sent=false dc=2") || !strings.Contains(got, "tmp_sessions=3 sent=true dc=4") {
		t.Fatalf("log:\n%s", got)
	}
}

func TestRetryLogNamesTheRequest(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	fail := telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error { return tgerr.New(500, "RPC_CALL_FAIL") })
	for _, ctx := range []context.Context{t.Context(), context.WithValue(t.Context(), middleware.RequestIDKey, "request-7")} {
		_ = retryMiddleware{max: 1}.Handle(fail)(ctx, &tg.UploadGetFileRequest{}, nil)
	}
	if got := out.String(); strings.Count(got, "\n") != 4 || strings.Count(got, "request_id=request-7") != 2 || strings.Count(got, "request_id") != 2 {
		t.Fatalf("log:\n%s", got)
	}
}

func TestLogTellsASilentDialFromARefusedOne(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	silent := func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, &net.OpError{Op: "dial", Err: ctx.Err()}
	}
	refused := func(context.Context, string, string) (net.Conn, error) {
		return nil, &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	}
	list := dcs.List{Options: []tg.DCOption{{ID: 2, IPAddress: "192.0.2.1", Port: 443}, {ID: 2, IPAddress: "192.0.2.2", Port: 443}}}
	for _, test := range []struct {
		dial dcs.DialFunc
		want string
	}{{silent, "result=no_answer"}, {refused, "result=refused"}} {
		out.Reset()
		pacer := newRedialPacer(dcs.Plain(dcs.PlainOptions{Dial: test.dial}))
		pacer.account = 42
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		_, err := pacer.Primary(ctx, 2, list)
		cancel()
		got := out.String()
		if err == nil || strings.Count(got, "\n") != 1 || !strings.Contains(got, "client_id=42 dc=2 media_only=false "+test.want) || strings.Contains(got, "192.0.2") {
			t.Errorf("Primary() = %v, want one line with %s and no address, log:\n%s", err, test.want, got)
		}
	}
}

func TestClientEndsForAnotherDCOnceAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var factory Factory
		for _, step := range []struct {
			after   time.Duration
			account int64
			want    bool
		}{{0, 7, true}, {0, 7, false}, {0, 8, true}, {59 * time.Second, 7, false}, {time.Second, 7, true}, {59 * time.Second, 7, false}} {
			time.Sleep(step.after)
			if got := factory.mayEndForOtherDC(step.account); got != step.want {
				t.Fatalf("account %d after %s more: %t, want %t", step.account, step.after, got, step.want)
			}
		}
	})
}
