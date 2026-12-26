package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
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

func TestFactoryTellsWhichAccountsWait(t *testing.T) {
	clock := newFakeFloodClock()
	factory := &Factory{floodClock: clock.clock()}
	start := clock.clock().now()
	factory.floodGate(1).Note(tg.UploadGetFileRequestTypeID, time.Minute)
	factory.floodGate(1).Note(tg.UploadSaveFilePartRequestTypeID, time.Hour)
	factory.floodGate(2).Note(tg.UploadGetFileRequestTypeID, time.Second)
	factory.floodGate(3)
	if waits := factory.FloodWaits(); len(waits) != 2 || !waits[1].Equal(start.Add(time.Hour)) || !waits[2].Equal(start.Add(time.Second)) {
		t.Fatalf("FloodWaits() = %v", waits)
	}
	_ = clock.clock().sleep(t.Context(), 2*time.Second)
	if waits := factory.FloodWaits(); len(waits) != 1 || waits[1].IsZero() {
		t.Fatalf("FloodWaits() = %v after the short wait", waits)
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

// load-3 wrote 148 lines for 38 waits: parallel requests are each told a slightly later end.
func TestFloodGateLogsAWaitOnce(t *testing.T) {
	records := &floodRecords{}
	clock := newFakeFloodClock()
	gate := newFloodGate(1, clock.clock(), 0)
	answer := func(input bin.Encoder, seconds int) {
		_ = gate.noteAnswer(t.Context(), input, tgerr.New(420, fmt.Sprintf("FLOOD_WAIT_%d", seconds)), slog.New(records))
	}
	for _, step := range []struct {
		name    string
		after   time.Duration
		input   bin.Encoder
		seconds int
		lines   int
		left    time.Duration
	}{
		{"new wait", 0, &tg.UploadSaveBigFilePartRequest{}, 2, 1, 2 * time.Second},
		{"later answer of the same wait", 300 * time.Millisecond, &tg.UploadSaveBigFilePartRequest{}, 2, 1, 2 * time.Second},
		{"last answer after the first end", 1900 * time.Millisecond, &tg.UploadSaveBigFilePartRequest{}, 1, 1, time.Second},
		{"another method", 0, &tg.UploadGetFileRequest{}, 2, 2, 2 * time.Second},
		{"a much longer wait", 0, &tg.UploadSaveBigFilePartRequest{}, 600, 3, 600 * time.Second},
		{"next wait", 601 * time.Second, &tg.UploadSaveBigFilePartRequest{}, 1, 4, time.Second},
	} {
		_ = clock.sleep(t.Context(), step.after)
		answer(step.input, step.seconds)
		if left, _ := gate.remaining(rpcKey(step.input)); left != step.left {
			t.Errorf("%s: %v left, want %v", step.name, left, step.left)
		}
		if got := len(records.records); got != step.lines {
			t.Errorf("%s: %d lines, want %d", step.name, got, step.lines)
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

// notingContext notes a flood wait when somebody asks for its end, as another
// request can do between two looks at the gate.
type notingContext struct {
	context.Context
	note func()
}

func (c notingContext) Err() error { c.note(); return c.Context.Err() }

func TestFailFastRequestNeverWaitsAtTheGate(t *testing.T) {
	clock := newFakeFloodClock()
	gate := newFloodGate(1, clock.clock(), time.Hour)
	ctx := notingContext{
		context.WithValue(t.Context(), floodGateSlotKey{}, &floodGateSlot{failFast: true}),
		sync.OnceFunc(func() { gate.Note(tg.UploadGetFileRequestTypeID, 30*time.Second) }),
	}
	for _, flooded := range []bool{false, true} { // the first request passes before the flood wait is known
		err := gate.admit(ctx, tg.UploadGetFileRequestTypeID)
		if _, refused := errors.AsType[*floodedError](err); refused != flooded || !flooded && err != nil {
			t.Errorf("admit() = %v, want it refused: %t", err, flooded)
		}
	}
	if len(clock.sleeps) != 0 {
		t.Errorf("waited %v", clock.sleeps)
	}
}

// A request in the pause before its retry asks the gate again, which another request has closed meanwhile.
func TestRetryAsksTheFloodGateAgain(t *testing.T) {
	const wait = 30 * time.Second
	for _, test := range []struct {
		name             string
		maxWait, timeout time.Duration
		failFast         bool
		took             time.Duration
		check            func(error) bool
	}{
		{"waits", time.Minute, time.Minute, false, wait + 100*time.Millisecond, func(err error) bool { return err == nil }},
		{"above the longest wait", 10 * time.Second, time.Minute, false, 500 * time.Millisecond, func(err error) bool { return tgerr.Is(err, "FLOOD_WAIT") }},
		{"beyond the deadline", time.Minute, 20 * time.Second, false, 500 * time.Millisecond, func(err error) bool {
			return errors.Is(err, context.DeadlineExceeded) && tgerr.Is(err, "RPC_CALL_FAIL")
		}},
		{"other account", time.Minute, time.Minute, true, 500 * time.Millisecond, func(err error) bool {
			_, ok := errors.AsType[*floodedError](err)
			return ok
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			records := &floodRecords{}
			previous := slog.Default()
			slog.SetDefault(slog.New(records))
			t.Cleanup(func() { slog.SetDefault(previous) })
			synctest.Test(t, func(t *testing.T) {
				factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", MaxRetries: 3, FloodWaitMaxWait: test.maxWait})
				if err != nil {
					t.Fatal(err)
				}
				factory.floodClock.jitter = func(time.Duration) time.Duration { return 0 }
				started := time.Now()
				closed := func() bool { left, _ := factory.floodGate(1).remaining(tg.UploadGetFileRequestTypeID); return left > 0 }
				sends := 0
				invoker := factory.wrapInvoker(1, telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
					if sends++; closed() {
						t.Errorf("sent after %s, during the flood wait", time.Since(started))
					}
					if sends == 1 {
						return tgerr.New(500, "RPC_CALL_FAIL")
					}
					return nil
				}))
				go func() {
					time.Sleep(100 * time.Millisecond)
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					_ = factory.wrapInvoker(1, telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
						return tgerr.New(420, "FLOOD_WAIT_30")
					})).Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
				}()
				ctx, cancel := context.WithTimeout(t.Context(), test.timeout)
				defer cancel()
				if test.failFast {
					ctx = context.WithValue(ctx, floodGateSlotKey{}, &floodGateSlot{failFast: true})
				}
				err = invoker.Invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
				if took := time.Since(started); !test.check(err) || took != test.took {
					t.Errorf("request = %v after %s", err, took)
				}
				time.Sleep(started.Add(wait + 100*time.Millisecond).Sub(time.Now()))
				synctest.Wait()
				if closed() || len(records.records) != 1 {
					t.Errorf("wait longer than that of Telegram, or %d log records", len(records.records))
				}
			})
		})
	}
}

// Whoever waits as long as the refusal says must not wait for the part that has passed.
func TestFloodGateRefusesWithTheWaitThatIsLeft(t *testing.T) {
	clock := newFakeFloodClock()
	gate := newFloodGate(1, clock.clock(), 5*time.Minute)
	key := uint32(tg.ContactsResolveUsernameRequestTypeID)
	gate.Note(key, 7*time.Hour)
	_ = clock.sleep(t.Context(), 6*time.Hour)
	if wait, ok := tgerr.AsFloodWait(gate.Wait(t.Context(), key)); !ok || wait != time.Hour {
		t.Fatalf("refused with a wait of %s (%t), want 1h", wait, ok)
	}
}

func TestWithoutFloodWaitReturnsTheRefusalAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", MaxRetries: 3, FloodWaitMaxWait: 5 * time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		for _, input := range []bin.Encoder{&tg.ChannelsGetMessagesRequest{}, &tg.MessagesGetHistoryRequest{}} {
			sends, started := 0, time.Now()
			invoker := factory.wrapInvoker(1, telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
				if sends++; sends == 1 {
					return tgerr.New(420, "FLOOD_WAIT_31")
				}
				return nil
			}))
			for range 2 { // the second meets the closed gate
				if wait, ok := tgerr.AsFloodWait(invoker.Invoke(WithoutFloodWait(t.Context()), input, nil)); !ok || wait != 31*time.Second {
					t.Errorf("%T: refused with a wait of %s (%t), want 31s", input, wait, ok)
				}
			}
			if sends != 1 || time.Since(started) != 0 {
				t.Errorf("%T: %d requests within %s", input, sends, time.Since(started))
			}
			if err := invoker.Invoke(t.Context(), input, nil); err != nil || sends != 2 || time.Since(started) < 31*time.Second {
				t.Errorf("%T: a patient request = %v after %s", input, err, time.Since(started))
			}
		}
	})
}
