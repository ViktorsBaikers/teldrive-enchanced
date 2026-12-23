package telegramstore

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

type fakeFloodClock struct {
	mu     sync.Mutex
	t      time.Time
	sleeps []time.Duration
}

func newFakeFloodClock() *fakeFloodClock { return &fakeFloodClock{t: time.Now()} }

func (c *fakeFloodClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeFloodClock) sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sleeps = append(c.sleeps, d)
	c.t = c.t.Add(d)
	return ctx.Err()
}

// jitter always takes the cap, so wake-ups stay deterministic.
func (c *fakeFloodClock) clock() floodClock {
	return floodClock{now: c.now, sleep: c.sleep, jitter: func(limit time.Duration) time.Duration { return limit }}
}

type floodRecords struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *floodRecords) Enabled(context.Context, slog.Level) bool { return true }
func (h *floodRecords) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *floodRecords) WithGroup(string) slog.Handler            { return h }
func (h *floodRecords) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if r.Message == "telegram.flood_wait" {
		h.records = append(h.records, r.Clone())
	}
	return nil
}

func TestAccountFloodGateSharesWaitAcrossClients(t *testing.T) {
	records := &floodRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(records))
	t.Cleanup(func() { slog.SetDefault(previous) })

	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", FloodWaitMaxWait: 5 * time.Minute, FloodWaitMaxRetries: 5})
	if err != nil {
		t.Fatal(err)
	}
	clock := newFakeFloodClock()
	factory.floodClock = clock.clock()
	start := clock.now()
	reachedAt := func(sent *time.Duration, err error) tg.Invoker {
		return telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
			*sent = clock.now().Sub(start)
			return err
		})
	}
	ctx := context.Background()

	var first, second, other time.Duration
	err = factory.wrapInvoker(1, reachedAt(&first, tgerr.New(420, "FLOOD_WAIT_5"))).
		Invoke(ctx, &tg.ChannelsDeleteMessagesRequest{}, &tg.MessagesAffectedMessages{})
	if _, ok := tgerr.AsFloodWait(err); !ok {
		t.Fatalf("first client error = %v, want FLOOD_WAIT", err)
	}
	if err := factory.wrapInvoker(2, reachedAt(&other, nil)).Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{}); err != nil {
		t.Fatal(err)
	}
	if other != 0 {
		t.Fatalf("account 2 sent after %v, want no delay", other)
	}
	if err := factory.wrapInvoker(1, reachedAt(&second, nil)).Invoke(ctx, &tg.ChannelsDeleteMessagesRequest{}, &tg.MessagesAffectedMessages{}); err != nil {
		t.Fatal(err)
	}
	if second < 5*time.Second {
		t.Fatalf("second client of account 1 sent after %v, want >= 5s", second)
	}
	if len(records.records) != 1 {
		t.Fatalf("telegram.flood_wait records = %d, want 1", len(records.records))
	}
	attrs := map[string]slog.Value{}
	records.records[0].Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value; return true })
	if attrs["account_id"].Int64() != 1 || attrs["wait_seconds"].Int64() != 5 || attrs["rpc_type"].String() != "channels.deleteMessages" {
		t.Fatalf("flood log attrs = %v", attrs)
	}
}

func TestFloodGateStopsAtMaxWait(t *testing.T) {
	clock := newFakeFloodClock()
	gate := newFloodGate(1, clock.clock(), 5*time.Minute)
	calls := 0
	next := telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
		calls++
		return tgerr.New(420, "FLOOD_WAIT_600")
	})
	err := gate.Middleware(5*time.Minute, 5, slog.Default()).Handle(next).
		Invoke(context.Background(), &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
	if d, ok := tgerr.AsFloodWait(err); !ok || d != 600*time.Second {
		t.Fatalf("error = %v, want FLOOD_WAIT_600", err)
	}
	if calls != 1 || len(clock.sleeps) != 0 {
		t.Fatalf("calls = %d, sleeps = %v, want one call and no sleep", calls, clock.sleeps)
	}
}

func TestFloodGateRecordsWaitAboveMaxWait(t *testing.T) {
	records := &floodRecords{}
	previous := slog.Default()
	slog.SetDefault(slog.New(records))
	t.Cleanup(func() { slog.SetDefault(previous) })

	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", FloodWaitMaxWait: 5 * time.Minute, FloodWaitMaxRetries: 5})
	if err != nil {
		t.Fatal(err)
	}
	clock := newFakeFloodClock()
	factory.floodClock = clock.clock()
	calls := 0
	upstream := func(err error) tg.Invoker {
		return telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
			calls++
			return err
		})
	}
	ctx := context.Background()
	flood := tgerr.New(420, "FLOOD_WAIT_600")
	for _, step := range []struct {
		account int64
		input   bin.Encoder
	}{{1, &tg.UploadGetFileRequest{}}, {2, &tg.ChannelsDeleteMessagesRequest{}}} {
		calls = 0
		if err := factory.wrapInvoker(step.account, upstream(flood)).Invoke(ctx, step.input, &tg.UploadFileBox{}); !tgerr.Is(err, "FLOOD_WAIT") {
			t.Fatalf("account %d first error = %v, want FLOOD_WAIT", step.account, err)
		}
		err := factory.wrapInvoker(step.account, upstream(nil)).Invoke(ctx, step.input, &tg.UploadFileBox{})
		if d, ok := tgerr.AsFloodWait(err); !ok || d != 600*time.Second {
			t.Fatalf("account %d second client error = %v, want noted FLOOD_WAIT_600", step.account, err)
		}
		if calls != 1 || len(clock.sleeps) != 0 {
			t.Fatalf("account %d upstream calls = %d, sleeps = %v, want 1 call and no sleep", step.account, calls, clock.sleeps)
		}
		if len(records.records) != int(step.account) {
			t.Fatalf("account %d telegram.flood_wait records = %d, want %d", step.account, len(records.records), step.account)
		}
	}
}

func TestFloodGateJittersWakeUp(t *testing.T) {
	clock := newFakeFloodClock()
	gate := newFloodGate(1, clock.clock(), 0)
	gate.Note(tg.UploadGetFileRequestTypeID, 30*time.Second)
	if err := gate.Wait(context.Background(), tg.UploadGetFileRequestTypeID); err != nil {
		t.Fatal(err)
	}
	if len(clock.sleeps) != 1 || clock.sleeps[0] != 31*time.Second {
		t.Fatalf("sleeps = %v, want 30s plus 1s jitter cap", clock.sleeps)
	}
}

func TestFloodGateScopesWaitToFloodedMethod(t *testing.T) {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", FloodWaitMaxWait: 5 * time.Minute, FloodWaitMaxRetries: 5})
	if err != nil {
		t.Fatal(err)
	}
	clock := newFakeFloodClock()
	factory.floodClock = clock.clock()
	invoke := func(ctx context.Context, account int64, input bin.Encoder, upstreamErr error) (time.Duration, error) {
		start := clock.now()
		var sent time.Duration
		err := factory.wrapInvoker(account, telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
			sent = clock.now().Sub(start)
			return upstreamErr
		})).Invoke(ctx, input, &tg.UploadFileBox{})
		return sent, err
	}
	// A deadline shorter than the wait makes the flooded request fail without advancing the clock.
	short := func() context.Context {
		ctx, cancel := context.WithDeadline(context.Background(), clock.now().Add(time.Second))
		t.Cleanup(cancel)
		return ctx
	}
	ctx := context.Background()

	if _, err := invoke(short(), 1, &tg.UploadSaveBigFilePartRequest{}, tgerr.New(420, "FLOOD_PREMIUM_WAIT_5")); err == nil {
		t.Fatal("flooded saveBigFilePart succeeded")
	}
	if sent, err := invoke(ctx, 1, &tg.UploadGetFileRequest{}, nil); err != nil || sent != 0 {
		t.Fatalf("getFile after saveBigFilePart flood: sent after %v, err %v; want no delay", sent, err)
	}

	if _, err := invoke(short(), 2, &tg.UploadGetFileRequest{}, tgerr.New(420, "FLOOD_WAIT_5")); err == nil {
		t.Fatal("flooded getFile succeeded")
	}
	if sent, err := invoke(ctx, 2, &tg.UploadGetFileRequest{}, nil); err != nil || sent < 5*time.Second {
		t.Fatalf("getFile after getFile flood: sent after %v, err %v; want >= 5s", sent, err)
	}

	if _, err := invoke(ctx, 3, &tg.UploadSaveBigFilePartRequest{}, tgerr.New(420, "FLOOD_WAIT_600")); !tgerr.Is(err, "FLOOD_WAIT") {
		t.Fatalf("over-max-wait flood error = %v, want FLOOD_WAIT", err)
	}
	if sent, err := invoke(ctx, 3, &tg.UploadGetFileRequest{}, nil); err != nil || sent != 0 {
		t.Fatalf("getFile after over-max-wait saveBigFilePart flood: sent after %v, err %v; want no delay", sent, err)
	}
	calls := 0
	if err := factory.wrapInvoker(3, telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
		calls++
		return nil
	})).Invoke(ctx, &tg.UploadSaveBigFilePartRequest{}, &tg.UploadFileBox{}); !tgerr.Is(err, "FLOOD_WAIT") || calls != 0 {
		t.Fatalf("saveBigFilePart during over-max-wait flood: err %v, calls %d; want noted FLOOD_WAIT and no send", err, calls)
	}
}

func TestDownloadFloodedOnlyDuringGetFileWait(t *testing.T) {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", FloodWaitMaxWait: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	clock := newFakeFloodClock()
	factory.floodClock = clock.clock()
	if factory.DownloadFlooded(1) {
		t.Fatal("unknown account is flooded")
	}
	factory.floodGate(1).Note(tg.UploadGetFileRequestTypeID, time.Hour)
	factory.floodGate(2).Note(tg.ChannelsGetMessagesRequestTypeID, time.Hour)
	if !factory.DownloadFlooded(1) || factory.DownloadFlooded(2) {
		t.Fatalf("flooded = %t and %t, want true and false", factory.DownloadFlooded(1), factory.DownloadFlooded(2))
	}
	_ = clock.sleep(t.Context(), time.Hour)
	if factory.DownloadFlooded(1) {
		t.Fatal("account is flooded after its wait")
	}
}

func TestUploadFloodedByEachRequestOfAnUpload(t *testing.T) {
	factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", FloodWaitMaxWait: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	for account, method := range []uint32{tg.UploadGetFileRequestTypeID, tg.UploadSaveFilePartRequestTypeID, tg.UploadSaveBigFilePartRequestTypeID, tg.MessagesSendMediaRequestTypeID} {
		factory.floodGate(int64(account)).Note(method, time.Hour)
		if got := factory.UploadFlooded(int64(account)); got != (account > 0) {
			t.Errorf("UploadFlooded() = %t during a wait for method %#x", got, method)
		}
	}
}
