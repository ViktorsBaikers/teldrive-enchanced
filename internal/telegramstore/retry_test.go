package telegramstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func TestIsTransientTelegramErrorMatchesRPCTimeout(t *testing.T) {
	err := tgerr.New(-503, "Timeout")
	if !isTransientTelegramError(err) {
		t.Fatalf("isTransientTelegramError(%v) = false, want true", err)
	}
}

func TestRetryMiddlewareBrokenPipeRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", MaxRetries: 3})
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		input := &tg.UploadSaveBigFilePartRequest{FileID: 42, FilePart: 320, FileTotalParts: 400, Bytes: []byte("part bytes")}
		output := &tg.BoolBox{}
		var attempts []time.Duration
		// PooledAPI uses this same middleware chain around the pool invoker.
		invoke := factory.wrapInvoker(6281510898, telegram.InvokeFunc(func(_ context.Context, gotInput bin.Encoder, gotOutput bin.Decoder) error {
			if gotInput != input || gotOutput != output {
				t.Fatal("retry changed the RPC input or output")
			}
			elapsed := time.Since(started)
			attempts = append(attempts, elapsed)
			if elapsed < 1500*time.Millisecond {
				return errors.New("rpcDoRequest: retryUntilAck: send: write: write intermediate: write tcp 172.18.0.4:39140->91.108.56.134:443: write: broken pipe")
			}
			return nil
		}))
		if err := invoke.Invoke(WithClientID(context.Background(), 6281510898), input, output); err != nil {
			t.Fatalf("invoke() error = %v", err)
		}
		want := []time.Duration{0, 500 * time.Millisecond, 1500 * time.Millisecond}
		if !slices.Equal(attempts, want) {
			t.Fatalf("attempt times = %v, want %v", attempts, want)
		}
	})
}

func TestRetryMiddlewareStops(t *testing.T) {
	transient := errors.New("write: broken pipe")
	permanent := tgerr.New(400, "FILE_PART_INVALID")
	for _, tc := range []struct {
		name      string
		max       int
		err       error
		wantCalls int
		wantDelay time.Duration
	}{
		{name: "exhausted", max: 3, err: transient, wantCalls: 4, wantDelay: 3500 * time.Millisecond},
		{name: "disabled", max: 0, err: transient, wantCalls: 1},
		{name: "permanent", max: 3, err: permanent, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				calls := 0
				invoke := (retryMiddleware{max: tc.max}).Handle(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
					calls++
					return tc.err
				}))
				if err := invoke(context.Background(), nil, nil); !errors.Is(err, tc.err) {
					t.Fatalf("invoke() error = %v, want %v", err, tc.err)
				}
				if calls != tc.wantCalls || time.Since(started) != tc.wantDelay {
					t.Fatalf("calls = %d, elapsed = %v; want %d, %v", calls, time.Since(started), tc.wantCalls, tc.wantDelay)
				}
			})
		})
	}
}

func TestRetryMiddlewareCancellation(t *testing.T) {
	for _, timeout := range []time.Duration{0, 100 * time.Millisecond} {
		t.Run(timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				started := time.Now()
				calls := 0
				invoke := (retryMiddleware{max: 10}).Handle(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
					calls++
					return errors.New("write: broken pipe")
				}))
				if err := invoke(ctx, nil, nil); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("invoke() error = %v, want deadline exceeded", err)
				}
				wantCalls := 1
				if timeout == 0 {
					wantCalls = 0
				}
				if calls != wantCalls || time.Since(started) != timeout {
					t.Fatalf("calls = %d, elapsed = %v; want %d, %v", calls, time.Since(started), wantCalls, timeout)
				}
			})
		})
	}
}

func TestTelegramRetryDelay(t *testing.T) {
	for attempt, want := range []time.Duration{
		500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 10 * time.Second, 10 * time.Second,
	} {
		if got := telegramRetryDelay(attempt); got != want {
			t.Fatalf("telegramRetryDelay(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func TestRetryMiddlewareRetriesRPCTimeout(t *testing.T) {
	var calls atomic.Int32
	middleware := retryMiddleware{max: 2}
	invoke := middleware.Handle(telegram.InvokeFunc(func(_ context.Context, _ bin.Encoder, _ bin.Decoder) error {
		if calls.Add(1) == 1 {
			return tgerr.New(-503, "Timeout")
		}
		return nil
	}))

	if err := invoke(context.Background(), nil, nil); err != nil {
		t.Fatalf("invoke() error = %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("calls = %d, want 2", got)
	}
}

func TestRetryMiddlewareRetriesConnectionResetByPeer(t *testing.T) {
	var calls atomic.Int32
	middleware := retryMiddleware{max: 2}
	invoke := middleware.Handle(telegram.InvokeFunc(func(_ context.Context, _ bin.Encoder, _ bin.Decoder) error {
		if calls.Add(1) == 1 {
			return errors.New("send: write: write padded intermediate: write tcp 10.89.0.13:33760->10.89.0.3:443: write: connection reset by peer")
		}
		return nil
	}))

	if err := invoke(context.Background(), nil, nil); err != nil {
		t.Fatalf("invoke() error = %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("calls = %d, want 2", got)
	}
}

func TestRetryMiddlewareDoesNotRetryChannelCreation(t *testing.T) {
	transient := tgerr.New(-503, "Timeout")
	calls := 0
	invoke := retryMiddleware{max: 3}.Handle(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
		calls++
		return transient
	}))
	err := invoke(context.Background(), &tg.ChannelsCreateChannelRequest{Title: "storage"}, &tg.UpdatesBox{})
	if !errors.Is(err, transient) {
		t.Fatalf("invoke() error = %v, want %v", err, transient)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestRetryMiddlewareKeepsTelegramErrorWhenDeadlineEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		refusal := tgerr.New(-503, "Timeout")
		invoke := retryMiddleware{max: 10}.Handle(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
			return refusal
		}))
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err := invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want the deadline", err)
		}
		if rpc, ok := tgerr.As(err); !ok || rpc.Code != -503 {
			t.Fatalf("error = %v, want Telegram's -503 kept with it", err)
		}

		// A cancel stays a plain cancel.
		ctx, cancel = context.WithCancel(context.Background())
		time.AfterFunc(time.Second, cancel)
		err = invoke(ctx, &tg.UploadGetFileRequest{}, &tg.UploadFileBox{})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want canceled", err)
		}
		if _, ok := tgerr.As(err); ok {
			t.Fatalf("a cancel carried the Telegram error: %v", err)
		}
	})
}

func TestRetryDeadlineErrorReadsAsTheTelegramError(t *testing.T) {
	err := deadlineWithCause(context.DeadlineExceeded, tgerr.New(-503, "Timeout"))
	if got, want := err.Error(), "rpc error code -503: Timeout (retried until the deadline)"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if got := deadlineWithCause(context.Canceled, tgerr.New(-503, "Timeout")); got != context.Canceled {
		t.Fatalf("cancel = %v, want the plain cancel", got)
	}
}

// lostResult is what gotd returns when a connection ends after Telegram acknowledged the request.
var lostResult = fmt.Errorf("engine forcibly closed: %w: %w", rpc.ErrResultLost, context.Canceled)

func TestRetryMiddlewareLostResult(t *testing.T) {
	for _, tc := range []struct {
		input  bin.Encoder
		repeat bool
	}{
		{&tg.UploadGetFileRequest{}, true},
		{&tg.UploadSaveFilePartRequest{}, true},
		{&tg.UploadSaveBigFilePartRequest{}, true},
		{&tg.MessagesSendMediaRequest{}, false},
		{&tg.ChannelsDeleteMessagesRequest{}, false},
		{&tg.ChannelsCreateChannelRequest{}, false},
	} {
		t.Run(rpcType(tc.input), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				err := retryMiddleware{max: 2}.Handle(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
					calls++
					return lostResult
				}))(t.Context(), tc.input, nil)
				want := 1
				if tc.repeat {
					want = 3
				}
				if !errors.Is(err, rpc.ErrResultLost) || calls != want {
					t.Fatalf("%d calls, error %v; want %d calls", calls, err, want)
				}
			})
		})
	}
}

func TestRetryMiddlewareSaveWithoutAnswer(t *testing.T) {
	silent := func(ctx context.Context) error { <-ctx.Done(); return fmt.Errorf("invoke pool: %w", ctx.Err()) }
	t.Run("repeated", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			started, calls := time.Now(), 0
			err := retryMiddleware{max: 1}.Handle(limitAnswers.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
				if calls++; calls == 1 {
					return silent(ctx)
				}
				return nil
			})))(t.Context(), &tg.UploadSaveBigFilePartRequest{}, nil)
			if took := time.Since(started); err != nil || calls != 2 || took != saveAnswerLimit+500*time.Millisecond {
				t.Fatalf("%d calls in %s, error %v", calls, took, err)
			}
		})
	})
	t.Run("bounded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			err := retryMiddleware{max: 1}.Handle(limitAnswers.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
				calls++
				return silent(ctx)
			})))(t.Context(), &tg.UploadSaveFilePartRequest{}, nil)
			if !errors.Is(err, context.DeadlineExceeded) || calls != 2 {
				t.Fatalf("%d calls, error %v", calls, err)
			}
		})
	})
	t.Run("other requests wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			started, calls := time.Now(), 0
			err := retryMiddleware{max: 1}.Handle(limitAnswers.Handle(telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
				calls++
				return silent(ctx)
			})))(ctx, &tg.MessagesSendMediaRequest{}, nil)
			if took := time.Since(started); !errors.Is(err, context.DeadlineExceeded) || calls != 1 || took != time.Hour {
				t.Fatalf("%d calls in %s, error %v", calls, took, err)
			}
		})
	})
}

// Neither the rate limiter nor a pool that opens its connection is Telegram's silence.
func TestSaveLimitDoesNotCountAQueue(t *testing.T) {
	for _, silent := range []bool{false, true} {
		t.Run(fmt.Sprintf("silent=%t", silent), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dc := &fakeDC{open: 2 * saveAnswerLimit}
				dc.answer = func(ctx context.Context, _ *fakeConn, _ bin.Decoder) error {
					if silent && dc.sent.Load() == 1 {
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				}
				pool := newCancelSafePool(dc.pool(1), 1, newRedialPacer(nil))
				defer pool.Close()
				limiter := telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(2 * saveAnswerLimit):
					}
					return limitAnswers.Handle(pool)(ctx, input, output)
				})
				started := time.Now()
				err := retryMiddleware{max: 1}.Handle(limiter)(t.Context(), &tg.UploadSaveFilePartRequest{}, &tg.BoolBox{})
				want, sent := 4*saveAnswerLimit, int32(1)
				if silent {
					want, sent = 7*saveAnswerLimit+500*time.Millisecond, 2 // on the open connection
				}
				if took := time.Since(started); err != nil || took != want || dc.sent.Load() != sent {
					t.Fatalf("sent %d times in %s, error %v; want %d times in %s", dc.sent.Load(), took, err, sent, want)
				}
			})
		})
	}
}

func TestSaveLimitStartsOncePerConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		fired := make(chan time.Duration, 1)
		timer := time.AfterFunc(saveAnswerLimit, func() { fired <- time.Since(started) })
		timer.Stop()
		call := &pooledCall{Context: t.Context(), input: &tg.UploadSaveFilePartRequest{}, pacer: newRedialPacer(nil), answerTimer: timer}
		encode := func() {
			if err := call.Encode(&bin.Buffer{}); err != nil {
				t.Fatal(err)
			}
		}
		encode()
		time.Sleep(time.Minute)
		_ = call.Err() // the pool asks before it takes another connection
		encode()
		time.Sleep(time.Minute)
		encode() // a resend on the same one
		if got := <-fired; got != time.Minute+saveAnswerLimit {
			t.Fatalf("the limit passed after %s, want %s", got, time.Minute+saveAnswerLimit)
		}
	})
}

// Every client of an account needs the limit, and inside the rate limiter.
func TestAccountMiddlewareLimitsSilentSaves(t *testing.T) {
	for _, test := range []struct {
		name      string
		rateLimit bool
		account   int64
	}{{"no rate limit", false, 1}, {"account", true, 1}, {"no account", true, 0}} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				config := FactoryConfig{AppID: 1, AppHash: "test", MaxRetries: 1}
				if test.rateLimit {
					config.RateLimit, config.RateInterval, config.RateBurst = true, 2*saveAnswerLimit, 1
				}
				factory, err := NewFactory(config)
				if err != nil {
					t.Fatal(err)
				}
				var sent []time.Duration
				started := time.Now()
				invoker := factory.wrapInvoker(test.account, telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, _ bin.Decoder) error {
					sent = append(sent, time.Since(started))
					if len(sent) != 2 {
						return nil
					}
					<-ctx.Done()
					return ctx.Err()
				}))
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				for range 2 {
					if err := invoker.Invoke(ctx, &tg.UploadSaveFilePartRequest{}, &tg.BoolBox{}); err != nil {
						t.Fatalf("sent at %s, error %v", sent, err)
					}
				}
				want := []time.Duration{0, 0, saveAnswerLimit + 500*time.Millisecond}
				if test.rateLimit {
					want = []time.Duration{0, 2 * saveAnswerLimit, 4 * saveAnswerLimit}
				}
				if !slices.Equal(sent, want) {
					t.Fatalf("sent at %s, want %s", sent, want)
				}
			})
		})
	}
}

// A flood wait before the lookup may last longer than the limit for its answer.
func TestAccountMiddlewareLimitsSilentLookups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", MaxRetries: 3})
		if err != nil {
			t.Fatal(err)
		}
		var sent []time.Duration
		started := time.Now()
		err = factory.wrapInvoker(1, telegram.InvokeFunc(func(ctx context.Context, _ bin.Encoder, _ bin.Decoder) error {
			sent = append(sent, time.Since(started))
			if len(sent) == 1 {
				return tgerr.New(420, "FLOOD_WAIT_60")
			}
			<-ctx.Done()
			return ctx.Err()
		})).Invoke(t.Context(), &tg.ChannelsGetMessagesRequest{}, &tg.MessagesMessagesBox{})
		if !errors.Is(err, context.DeadlineExceeded) || len(sent) != 2 || time.Since(started) != sent[1]+lookupAnswerLimit {
			t.Fatalf("sent at %s, ended after %s: %v", sent, time.Since(started), err)
		}
	})
}

// A busy pool says nothing about Telegram, but a lookup does not wait for it for ever.
func TestLookupWaitsForAConnection(t *testing.T) {
	for _, tt := range []struct {
		busy, ends time.Duration
		works      bool
	}{{25 * time.Second, 25 * time.Second, true}, {time.Hour, lookupConnectLimit, false}} {
		synctest.Test(t, func(t *testing.T) {
			pool := newCancelSafePool(instantPool{}, 1, newRedialPacer(nil))
			if err := pool.slots.Acquire(t.Context(), 1); err != nil {
				t.Fatal(err)
			}
			release := time.AfterFunc(tt.busy, func() { pool.slots.Release(1) })
			started := time.Now()
			err := limitAnswers.Handle(pool)(t.Context(), &tg.ChannelsGetMessagesRequest{ID: []tg.InputMessageClass{}, Channel: &tg.InputChannel{}}, &tg.MessagesMessagesBox{})
			if (err == nil) != tt.works || time.Since(started) != tt.ends {
				t.Errorf("busy for %s: %v after %s", tt.busy, err, time.Since(started))
			}
			release.Stop()
		})
	}
}

type instantPool struct{}

func (instantPool) Invoke(ctx context.Context, input bin.Encoder, _ bin.Decoder) error {
	return errors.Join(ctx.Err(), input.Encode(&bin.Buffer{}))
}

func (instantPool) Close() error { return nil }

// A chunk that the reader waits for is asked for each second, and one behind it, after an early
// first repeat, every 10 seconds until it is its turn. Neither waits longer than the growing
// delay of the other requests does for max-retries.
func TestRetryMiddlewareAsksOftenForAnAwaitedChunk(t *testing.T) {
	const never = time.Hour
	at := func(seconds ...float64) (times []time.Duration) {
		for _, s := range seconds {
			times = append(times, time.Duration(s*float64(time.Second)))
		}
		return times
	}
	chunk := &tg.UploadGetFileRequest{}
	for name, tt := range map[string]struct {
		input   bin.Encoder
		max     int
		awaited time.Duration // when the reader starts to wait
		want    []time.Duration
	}{
		"from the start":       {chunk, 4, 0, at(0, .5, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5)},
		"never":                {chunk, 4, never, at(0, .5, 7.5)},
		"never, 0 retries":     {chunk, 0, never, at(0)},
		"never, 1 retry":       {chunk, 1, never, at(0, .5)},
		"never, 10 retries":    {chunk, 10, never, at(0, .5, 10.5, 20.5, 30.5, 40.5, 50.5, 60.5, 65.5)},
		"late in a long delay": {chunk, 4, 6 * time.Second, at(0, .5, 6, 7, 7.5)},
		"early in one":         {chunk, 4, 700 * time.Millisecond, at(0, .5, 1.5, 2.5, 3.5, 4.5, 5.5, 6.5, 7.5)},
		"lookup":               {&tg.ChannelsGetMessagesRequest{}, 4, 0, at(0, .5, 1.5, 3.5, 7.5)},
		"write":                {&tg.UploadSaveBigFilePartRequest{}, 4, 0, at(0, .5, 1.5, 3.5, 7.5)},
		"write, 10 retries":    {&tg.UploadSaveBigFilePartRequest{}, 10, 0, at(0, .5, 1.5, 3.5, 7.5, 15.5, 25.5, 35.5, 45.5, 55.5, 65.5)},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				started, next := time.Now(), make(chan struct{})
				if tt.awaited != never {
					time.AfterFunc(tt.awaited, func() { close(next) })
					synctest.Wait()
				}
				ctx, _ := noteTries(t.Context(), next)
				var asked []time.Duration
				err := retryMiddleware{max: tt.max}.Handle(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
					asked = append(asked, time.Since(started))
					return tgerr.New(-503, "Timeout")
				}))(ctx, tt.input, nil)
				if !tgerr.Is(err, "Timeout") || !slices.Equal(asked, tt.want) {
					t.Errorf("asked at %v, error %v; want %v", asked, err, tt.want)
				}
			})
		})
	}
}
