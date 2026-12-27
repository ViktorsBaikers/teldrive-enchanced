package telegramstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/contentcrypto"
)

func TestPlanTelegramReadsAlignsShortTail(t *testing.T) {
	plans := planTelegramReads(557056, 1234, defaultTelegramReadParallel)
	if len(plans) != 1 {
		t.Fatalf("plans = %d, want 1", len(plans))
	}
	plan := plans[0]
	if plan.offset != 557056 || plan.limit != telegramReadAlign || plan.skip != 0 || plan.length != 1234 {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestGotdDownloadSessionRunsOneClientLifecycle(t *testing.T) {
	runner := &sessionCountingRunner{}
	storage := &GotdStorage{runner: runner}
	session, err := storage.OpenDownloadSession(context.Background(), 7)
	if err != nil {
		t.Fatalf("OpenDownloadSession() error = %v", err)
	}
	if got := runner.runs.Load(); got != 1 {
		t.Fatalf("runner calls = %d, want 1", got)
	}
	if err := session.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	if got := runner.runs.Load(); got != 1 {
		t.Fatalf("runner calls after close = %d, want 1", got)
	}
}

func TestGotdDownloadSessionStopsWhenRequestIsCanceled(t *testing.T) {
	runner := &sessionCountingRunner{}
	ctx, cancel := context.WithCancel(context.Background())
	session, err := (&GotdStorage{runner: runner}).OpenDownloadSession(ctx, 7)
	if err != nil {
		t.Fatalf("OpenDownloadSession() error = %v", err)
	}
	cancel()
	if err := session.Close(); err != nil {
		t.Fatalf("Close() after cancellation error = %v", err)
	}
	if got := runner.runs.Load(); got != 1 {
		t.Fatalf("runner calls = %d, want 1", got)
	}
}

type sessionCountingRunner struct{ runs atomic.Int32 }

func (r *sessionCountingRunner) Run(ctx context.Context, _ int64, operation Operation, fn func(context.Context, *tg.Client) error) error {
	r.runs.Add(1)
	if operation != OperationDownload {
		return ErrInvalidRequest
	}
	return fn(ctx, new(tg.Client))
}

func TestPlanTelegramReadsAlignsArbitraryRange(t *testing.T) {
	plans := planTelegramReads(101, telegramReadChunk+5000, defaultTelegramReadParallel)
	if len(plans) != 2 {
		t.Fatalf("plans = %d, want 2", len(plans))
	}
	first := plans[0]
	if first.offset != 0 || first.limit != telegramReadChunk || first.skip != 101 || first.length != telegramReadChunk-101 {
		t.Fatalf("first plan = %+v", first)
	}
	second := plans[1]
	if second.offset != telegramReadChunk || second.limit != 8192 || second.skip != 0 || second.length != 5101 {
		t.Fatalf("second plan = %+v", second)
	}
	for _, plan := range plans {
		if plan.offset%telegramReadAlign != 0 || plan.limit%telegramReadAlign != 0 || plan.limit > telegramReadChunk {
			t.Fatalf("unaligned plan = %+v", plan)
		}
	}
}

func TestPlanTelegramReadsStaysWithinTelegramBoundaries(t *testing.T) {
	const start, length = int64(1474560 + 17), int64(13926400)
	next := start
	plans := planTelegramReads(start, length, 1000)
	if want := int((start+length-1)/telegramReadChunk-start/telegramReadChunk) + 1; len(plans) != want {
		t.Fatalf("plans = %d, want one per touched MiB, %d", len(plans), want)
	}
	for _, plan := range plans {
		if plan.offset%telegramReadAlign != 0 || plan.limit%telegramReadAlign != 0 {
			t.Fatalf("unaligned plan: %+v", plan)
		}
		if plan.limit <= 0 || plan.limit > telegramReadChunk {
			t.Fatalf("invalid limit: %+v", plan)
		}
		end := plan.offset + int64(plan.limit) - 1
		if plan.offset/telegramReadChunk != end/telegramReadChunk {
			t.Fatalf("plan crosses 1 MiB boundary: %+v", plan)
		}
		if plan.offset+int64(plan.skip) != next || plan.length <= 0 || plan.skip+plan.length > plan.limit {
			t.Fatalf("plan does not continue at %d: %+v", next, plan)
		}
		next += int64(plan.length)
	}
	if next != start+length {
		t.Fatalf("plans end at %d, want %d", next, start+length)
	}
}

// A stream may start at any encrypted block of a part, wherever the client of Teldrive 1 ended the part.
func TestPlansBeginAtEveryBlockOfAPart(t *testing.T) {
	const header, block = 32, 65552
	for _, size := range []int64{2 << 30, 2<<30 - 1, 1<<30 + 12345, 512<<20 + block + 17} {
		for number := int64(0); header+number*block < size; number++ {
			for _, precise := range []bool{true, false} {
				start := header + number*block
				remaining := min(size-start, 3*block)
				next, end := start, start+remaining
				plans := planTelegramStart(start, remaining, precise)
				for len(plans) > 0 || next < end {
					if len(plans) == 0 {
						plans = []telegramReadPlan{planTelegramRead(next, end-next, precise)}
					}
					plan := plans[0]
					plans = plans[1:]
					if plan.offset+int64(plan.skip) != next || plan.length <= 0 || plan.skip+plan.length > plan.limit || plan.offset%telegramReadAlign != 0 || plan.limit%telegramReadAlign != 0 || plan.offset/telegramReadChunk != (plan.offset+int64(plan.limit)-1)/telegramReadChunk {
						t.Fatalf("part of %d bytes, block %d, precise %t: %+v does not continue at %d", size, number, precise, plan, next)
					}
					next += int64(plan.length)
				}
				if next != end {
					t.Fatalf("part of %d bytes, block %d, precise %t: plans end at %d, want %d", size, number, precise, next, end)
				}
			}
		}
	}
}

func TestPlanTelegramReadsPreciseAfterSeek(t *testing.T) {
	plans := planTelegramReads(4096, telegramReadChunk, 100)
	want := []telegramReadPlan{
		{offset: 4096, limit: telegramReadChunk - 4096, length: telegramReadChunk - 4096},
		{offset: telegramReadChunk, limit: 4096, length: 4096},
	}
	if !slices.Equal(plans, want) {
		t.Fatalf("plans = %+v, want %+v", plans, want)
	}
	plans = planTelegramReads(4096+17, 8192, 100)
	if want := []telegramReadPlan{{offset: 4096, limit: 12288, skip: 17, length: 8192}}; !slices.Equal(plans, want) {
		t.Fatalf("short range plans = %+v, want %+v", plans, want)
	}
}

func TestPlanTelegramStart(t *testing.T) {
	const kib, block = 1024, telegramReadChunk
	for _, tt := range []struct {
		name              string
		offset, remaining int64
		precise, power    []telegramReadPlan // power is nil when it equals precise
	}{
		{"start of a block", 0, 4 * block,
			[]telegramReadPlan{{0, 128 * kib, 0, 128 * kib}, {128 * kib, 896 * kib, 0, 896 * kib}},
			[]telegramReadPlan{{0, 128 * kib, 0, 128 * kib}, {0, block, 128 * kib, 896 * kib}}},
		{"second page", 4 * kib, 4 * block,
			[]telegramReadPlan{{4 * kib, 128 * kib, 0, 128 * kib}, {132 * kib, 892 * kib, 0, 892 * kib}},
			[]telegramReadPlan{{4 * kib, 128 * kib, 0, 128 * kib}, {4 * kib, 512 * kib, 128 * kib, 384 * kib}}},
		{"unaligned", block + 4*kib + 17, 4 * block,
			[]telegramReadPlan{{block + 4*kib, 128 * kib, 17, 128*kib - 17}, {block + 132*kib, 892 * kib, 0, 892 * kib}},
			[]telegramReadPlan{{block + 4*kib, 128 * kib, 17, 128*kib - 17}, {block + 4*kib, 512 * kib, 128 * kib, 384 * kib}}},
		{"last page of a block", block - 4*kib, 4 * block,
			[]telegramReadPlan{{block - 4*kib, 4 * kib, 0, 4 * kib}}, nil},
		{"96 KiB before the end of a block", block - 96*kib + 17, 4 * block,
			[]telegramReadPlan{{block - 96*kib, 96 * kib, 17, 96*kib - 17}},
			[]telegramReadPlan{{block - 96*kib, 64 * kib, 17, 64*kib - 17}}},
		{"later block", 3 * block, 4 * block, []telegramReadPlan{{3 * block, block, 0, block}}, nil},
		{"short range", 0, 1000, []telegramReadPlan{{0, 4 * kib, 0, 1000}}, nil},
		{"exactly one small request", 17, 128*kib - 17, []telegramReadPlan{{0, 128 * kib, 17, 128*kib - 17}}, nil},
		{"one byte more", 17, 128*kib - 16,
			[]telegramReadPlan{{0, 128 * kib, 17, 128*kib - 17}, {128 * kib, 4 * kib, 0, 1}},
			[]telegramReadPlan{{0, 128 * kib, 17, 128*kib - 17}, {0, 256 * kib, 128 * kib, 1}}},
	} {
		for _, precise := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/precise=%t", tt.name, precise), func(t *testing.T) {
				want := tt.precise
				if !precise && tt.power != nil {
					want = tt.power
				}
				plans := planTelegramStart(tt.offset, tt.remaining, precise)
				if !slices.Equal(plans, want) {
					t.Fatalf("plans = %+v, want %+v", plans, want)
				}
				next := tt.offset
				for _, plan := range plans {
					if plan.offset%telegramReadAlign != 0 || plan.limit%telegramReadAlign != 0 || plan.limit <= 0 || !precise && !isPowerOfTwoLimit(plan.limit) {
						t.Errorf("invalid request %+v", plan)
					}
					if plan.offset/block != (plan.offset+int64(plan.limit)-1)/block {
						t.Errorf("request crosses a block: %+v", plan)
					}
					if plan.offset+int64(plan.skip) != next || plan.skip+plan.length > plan.limit {
						t.Errorf("request does not continue at %d: %+v", next, plan)
					}
					next += int64(plan.length)
				}
				// The extra request leaves all later ones where they were.
				if today := planTelegramRead(tt.offset, tt.remaining, precise); next != tt.offset+int64(today.length) {
					t.Errorf("first requests end at %d, want the end of %+v", next, today)
				}
			})
		}
	}
}

func TestTelegramRangeReaderFirstBytesDoNotWaitForALargeAnswer(t *testing.T) {
	answerTime := func(limit int) time.Duration { return time.Duration(limit/1024) * time.Millisecond }
	const offset = 4096 + 17
	source := make([]byte, 6*telegramReadChunk+10000)
	rand.NewChaCha8([32]byte{15}).Read(source)
	for _, rejected := range []bool{false, true} {
		t.Run(fmt.Sprintf("rejected=%t", rejected), func(t *testing.T) {
			preciseRejected.Store(rejected)
			t.Cleanup(func() { preciseRejected.Store(false) })
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var atOnce, sent atomic.Int32
				api := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
					request := input.(*tg.UploadGetFileRequest)
					sent.Add(1)
					if time.Since(start) == 0 {
						atOnce.Add(1)
					}
					time.Sleep(answerTime(request.Limit))
					end := min(request.Offset+int64(request.Limit), int64(len(source)))
					output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: source[request.Offset:end]}
					return nil
				}))
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				reader := newTelegramRangeReader(ctx, cancel, 32, 4)
				length := int64(len(source)) - offset
				go func() { reader.finish(reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, offset, length, nil)) }()
				// The HTTP handler waits for 64 KiB before it sends the first byte.
				first := make([]byte, 64*1024)
				if _, err := io.ReadFull(reader, first); err != nil {
					t.Fatal(err)
				}
				if waited := time.Since(start); waited != answerTime(telegramFirstRead) {
					t.Errorf("first bytes after %s, want %s", waited, answerTime(telegramFirstRead))
				}
				if got := atOnce.Load(); got != 4 {
					t.Errorf("requests sent at once = %d, want 4", got)
				}
				rest, err := io.ReadAll(reader)
				if err != nil || !bytes.Equal(append(first, rest...), source[offset:]) {
					t.Errorf("read %d bytes, error %v, want the source", len(first)+len(rest), err)
				}
				if want := len(planTelegramReads(offset, length, 100)) + 1; int(sent.Load()) != want {
					t.Errorf("requests = %d, want %d", sent.Load(), want)
				}
			})
		})
	}
}

func isPowerOfTwoLimit(limit int) bool { return limit > 0 && telegramReadChunk%limit == 0 }

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var log bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &log
}

// Two readers have four precise requests rejected at the same moment.
func TestPreciseRejectedFallsBack(t *testing.T) {
	for _, code := range []string{"LIMIT_INVALID", "OFFSET_INVALID"} {
		t.Run(code, func(t *testing.T) {
			t.Cleanup(func() { preciseRejected.Store(false) })
			log := captureLog(t)
			before := preciseRejections(t)
			source := make([]byte, 2*telegramReadChunk+10000)
			rand.NewChaCha8([32]byte{1}).Read(source)
			const rejections = 4
			var rejected atomic.Int32
			together := make(chan struct{})
			api := tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
				request := input.(*tg.UploadGetFileRequest)
				if !isPowerOfTwoLimit(request.Limit) {
					if rejected.Add(1) == rejections {
						close(together)
					}
					select {
					case <-together:
					case <-ctx.Done():
						return ctx.Err()
					}
					return tgerr.New(400, code)
				}
				end := min(request.Offset+int64(request.Limit), int64(len(source)))
				output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: source[request.Offset:end]}
				return nil
			}))
			read := func(offset int64) error {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				reader := newTelegramRangeReader(ctx, cancel, 32, 4)
				reader.dc = 4
				go func() {
					reader.finish(reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, offset, int64(len(source))-offset, nil))
				}()
				got, err := io.ReadAll(reader)
				if err != nil {
					return err
				}
				if !bytes.Equal(got, source[offset:]) {
					return fmt.Errorf("range at %d differs from the source", offset)
				}
				return nil
			}
			errs := make(chan error, 2)
			for range 2 {
				go func() { errs <- read(4096 + 17) }()
			}
			for range 2 {
				if err := <-errs; err != nil {
					t.Fatal(err)
				}
			}
			for _, plan := range planTelegramReads(4096, 2*telegramReadChunk, 100) {
				if !isPowerOfTwoLimit(plan.limit) {
					t.Fatalf("plan after rejection = %+v", plan)
				}
			}
			if err := read(12288); err != nil {
				t.Fatal(err)
			}
			if got := rejected.Load(); got != rejections {
				t.Fatalf("rejected requests = %d, want %d", got, rejections)
			}
			if got := strings.Count(log.String(), "telegram.precise_limit_rejected"); got != 1 || !strings.Contains(log.String(), "dc=4 limit=") {
				t.Fatalf("log records = %d, want 1: %s", got, log)
			}
			if got := preciseRejections(t) - before; got != 1 {
				t.Fatalf("counted rejections = %v, want 1", got)
			}
		})
	}
}

func preciseRejections(t *testing.T) float64 {
	t.Helper()
	return metricSamples(t, "teldrive_telegram_precise_limit_rejected_total ")["teldrive_telegram_precise_limit_rejected_total"]
}

// A rejection counts only when a power-of-two request for the same bytes works.
func TestPreciseRejectedNeedsWorkingFallback(t *testing.T) {
	for _, failure := range []error{tgerr.New(400, "FILE_REFERENCE_INVALID"), tgerr.New(400, "OFFSET_INVALID"), tgerr.New(420, "FLOOD_WAIT_30")} {
		t.Run(failure.Error(), func(t *testing.T) {
			t.Cleanup(func() { preciseRejected.Store(false) })
			log := captureLog(t)
			before := preciseRejections(t)
			var fallbacks atomic.Int32
			api := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, _ bin.Decoder) error {
				if !isPowerOfTwoLimit(input.(*tg.UploadGetFileRequest).Limit) {
					return tgerr.New(400, "LIMIT_INVALID")
				}
				fallbacks.Add(1)
				return failure
			}))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader := newTelegramRangeReader(ctx, cancel, 1, 1)
			err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 4096, telegramReadChunk-4096, nil)
			if !errors.Is(err, failure) || fallbacks.Load() != 1 {
				t.Fatalf("fill() error = %v after %d fallback requests", err, fallbacks.Load())
			}
			if got := preciseRejections(t) - before; got != 0 || preciseRejected.Load() || log.Len() != 0 {
				t.Fatalf("counted = %v, switched = %t, log = %q", got, preciseRejected.Load(), log)
			}
		})
	}
}

func TestPreciseFallbackKeepsOtherErrors(t *testing.T) {
	for _, tt := range []struct {
		name   string
		err    error
		offset int64
	}{
		{"flood wait", tgerr.New(420, "FLOOD_WAIT_30"), 4096},
		{"migrate", tgerr.New(303, "FILE_MIGRATE_4"), 4096},
		{"file reference", tgerr.New(400, "FILE_REFERENCE_INVALID"), 4096},
		{"expired file reference", tgerr.New(400, "FILE_REFERENCE_EXPIRED"), 4096},
		{"limit already a power of two", tgerr.New(400, "LIMIT_INVALID"), 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Cleanup(func() { preciseRejected.Store(false) })
			log := captureLog(t)
			var calls atomic.Int32
			api := tg.NewClient(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
				calls.Add(1)
				return tt.err
			}))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader := newTelegramRangeReader(ctx, cancel, 1, 1)
			err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, tt.offset, telegramReadChunk-tt.offset, nil)
			if !errors.Is(err, tt.err) {
				t.Fatalf("fill() error = %v, want %v", err, tt.err)
			}
			if calls.Load() != 1 || preciseRejected.Load() || log.Len() != 0 {
				t.Fatalf("calls = %d, switched = %t, log = %q", calls.Load(), preciseRejected.Load(), log)
			}
		})
	}
}

func TestTelegramRangeReaderBoundsReadAheadBehindSlowChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	releaseFirst := make(chan struct{})
	invoker := &pipelinedDownloadInvoker{
		started: make(chan int64, 3),
		releases: map[int64]<-chan struct{}{
			0: releaseFirst,
		},
	}
	api := tg.NewClient(invoker)
	reader := newTelegramRangeReader(ctx, cancel, 4, 2)
	errCh := make(chan error, 1)
	go func() {
		errCh <- reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, 2*telegramReadChunk, nil)
	}()

	started := map[int64]bool{}
	for len(started) < 2 {
		select {
		case offset := <-invoker.started:
			started[offset] = true
		case <-time.After(time.Second):
			t.Fatal("initial Telegram reads did not start")
		}
	}
	if !started[0] || !started[telegramFirstRead] {
		t.Fatalf("initial offsets = %#v", started)
	}
	select {
	case offset := <-invoker.started:
		t.Fatalf("read-ahead escaped ordered window while first chunk was stalled: offset %d", offset)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	select {
	case offset := <-invoker.started:
		if offset != telegramReadChunk {
			t.Fatalf("next offset = %d, want %d", offset, telegramReadChunk)
		}
	case <-time.After(time.Second):
		t.Fatal("next Telegram read did not start after stalled head completed")
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("fill() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("fill() did not complete")
	}
}

func TestTelegramRangeReaderRetriesTimedOutChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	invoker := &timeoutThenSuccessDownloadInvoker{}
	api := tg.NewClient(invoker)
	reader := newTelegramRangeReader(ctx, cancel, 2, 1)
	reader.timeout = 10 * time.Millisecond
	reader.attempts = 2

	if err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, telegramReadAlign, nil); err != nil {
		t.Fatalf("fill() error = %v", err)
	}
	if got := invoker.calls.Load(); got != 2 {
		t.Fatalf("download calls = %d, want 2", got)
	}
}

func TestTelegramRangeReaderRetriesRPCTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	invoker := &rpcTimeoutThenSuccessDownloadInvoker{}
	api := tg.NewClient(invoker)
	reader := newTelegramRangeReader(ctx, cancel, 2, 1)
	reader.attempts = 2

	if err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, telegramReadAlign, nil); err != nil {
		t.Fatalf("fill() error = %v", err)
	}
	if got := invoker.calls.Load(); got != 2 {
		t.Fatalf("download calls = %d, want 2", got)
	}
}

// A chunk that is shorter than the plan must not let the next one move up.
func TestTelegramRangeReaderShortAnswer(t *testing.T) {
	const size = 3*telegramReadChunk + 5
	source := make([]byte, size)
	rand.NewChaCha8([32]byte{7}).Read(source)
	for _, test := range []struct {
		name  string
		short int32 // answers for the second block that lack their last bytes
		want  int
		err   error
	}{
		{name: "once", short: 1, want: size},
		{name: "always", short: 100, want: telegramReadChunk, err: io.ErrUnexpectedEOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			var asked atomic.Int32
			api := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
				request := input.(*tg.UploadGetFileRequest)
				answer := source[request.Offset:min(request.Offset+int64(request.Limit), size)]
				if request.Offset == telegramReadChunk && asked.Add(1) <= test.short {
					answer = answer[:len(answer)-1000]
				}
				output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: bytes.Clone(answer)}
				return nil
			}))
			ctx, cancel := context.WithCancel(t.Context())
			reader := newTelegramRangeReader(ctx, cancel, 8, 4)
			defer reader.Close()
			go func() { reader.finish(reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, size, nil)) }()
			got, err := io.ReadAll(reader)
			if !errors.Is(err, test.err) || (err != nil) != (test.err != nil) {
				t.Errorf("read = %v, want %v", err, test.err)
			}
			// Chunks before the failed one may still be on their way when it fails.
			if len(got) > test.want || test.err == nil && len(got) < test.want || !bytes.Equal(got, source[:len(got)]) {
				t.Errorf("%d bytes that differ from the file, or not the first %d", len(got), test.want)
			}
			if asked.Load() != 2 {
				t.Errorf("short chunk asked %d times, want 2", asked.Load())
			}
		})
	}
}

func TestTelegramRangeReaderRefreshesExpiredFileReference(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	invoker := &expiringDownloadInvoker{}
	api := tg.NewClient(invoker)
	reader := newTelegramRangeReader(ctx, cancel, 2, 1)
	fresh := &tg.InputDocumentFileLocation{ID: 2}
	var refreshes atomic.Int32
	err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{ID: 1}, 0, telegramReadAlign, func(context.Context) (*tg.InputDocumentFileLocation, error) {
		refreshes.Add(1)
		return fresh, nil
	})
	if err != nil {
		t.Fatalf("fill() error = %v", err)
	}
	if got := invoker.calls.Load(); got != 2 {
		t.Fatalf("download calls = %d, want 2", got)
	}
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("refresh calls = %d, want 1", got)
	}
}

type expiringDownloadInvoker struct {
	calls atomic.Int32
}

func (i *expiringDownloadInvoker) Invoke(_ context.Context, input bin.Encoder, output bin.Decoder) error {
	request := input.(*tg.UploadGetFileRequest)
	if i.calls.Add(1) == 1 {
		return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	}
	if request.Location.(*tg.InputDocumentFileLocation).ID != 2 {
		return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	}
	box := output.(*tg.UploadFileBox)
	box.File = &tg.UploadFile{Bytes: make([]byte, request.Limit)}
	return nil
}

type pipelinedDownloadInvoker struct {
	started  chan int64
	releases map[int64]<-chan struct{}
}

func (i *pipelinedDownloadInvoker) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	request := input.(*tg.UploadGetFileRequest)
	i.started <- request.Offset
	if release := i.releases[request.Offset]; release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	box := output.(*tg.UploadFileBox)
	box.File = &tg.UploadFile{Bytes: make([]byte, request.Limit)}
	return nil
}

type timeoutThenSuccessDownloadInvoker struct {
	calls atomic.Int32
}

func (i *timeoutThenSuccessDownloadInvoker) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	request := input.(*tg.UploadGetFileRequest)
	if i.calls.Add(1) == 1 {
		<-ctx.Done()
		return ctx.Err()
	}
	box := output.(*tg.UploadFileBox)
	box.File = &tg.UploadFile{Bytes: make([]byte, request.Limit)}
	return nil
}

type rpcTimeoutThenSuccessDownloadInvoker struct {
	calls atomic.Int32
}

func (i *rpcTimeoutThenSuccessDownloadInvoker) Invoke(_ context.Context, input bin.Encoder, output bin.Decoder) error {
	request := input.(*tg.UploadGetFileRequest)
	if i.calls.Add(1) == 1 {
		return tgerr.New(-503, "Timeout")
	}
	box := output.(*tg.UploadFileBox)
	box.File = &tg.UploadFile{Bytes: make([]byte, request.Limit)}
	return nil
}

func TestTelegramRangeReaderDoesNotResendDuringFloodWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clock := newFakeFloodClock()
	start := clock.now()
	var sentAt []time.Duration
	upstream := telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		sentAt = append(sentAt, clock.now().Sub(start))
		if len(sentAt) == 1 {
			return tgerr.New(420, "FLOOD_WAIT_30")
		}
		output.(*tg.UploadFileBox).File = &tg.UploadFile{Bytes: make([]byte, input.(*tg.UploadGetFileRequest).Limit)}
		return nil
	})
	gate := newFloodGate(1, clock.clock(), 5*time.Minute)
	api := tg.NewClient(gate.Middleware(5*time.Minute, 5, slog.Default()).Handle(upstream))
	reader := newTelegramRangeReader(ctx, cancel, 2, 1)

	if err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, telegramReadAlign, nil); err != nil {
		t.Fatalf("fill() error = %v", err)
	}
	if len(sentAt) != 2 || sentAt[1] < 30*time.Second {
		t.Fatalf("upstream sends at %v, want exactly 2 with the second at >= 30s", sentAt)
	}
}

func TestTelegramRangeReaderReportsSessionCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := newTelegramRangeReader(ctx, cancel, 1, 1)
	reader.finish(context.Canceled)

	_, err := reader.Read(make([]byte, 8))
	if errors.Is(err, io.EOF) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("Read() error = %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestTelegramRangeReaderOwnCloseIsNotEOF(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := newTelegramRangeReader(ctx, cancel, 1, 1)
	reader.finish(context.Canceled)
	_ = reader.Close()

	for range 100 {
		if _, err := reader.Read(make([]byte, 8)); err != context.Canceled {
			t.Fatalf("Read() error = %v, want context.Canceled", err)
		}
	}
}

func TestTelegramRangeReaderReportsDeadlineNotEOF(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	reader := newTelegramRangeReader(ctx, cancel, 1, 1)
	reader.buffers <- &telegramRangeBuffer{buf: []byte("read")}
	reader.finish(ctx.Err())

	got, err := io.ReadAll(reader)
	if !errors.Is(err, context.DeadlineExceeded) || string(got) != "read" {
		t.Fatalf("ReadAll() = %q, %v, want the buffered bytes and context.DeadlineExceeded", got, err)
	}
}

func TestTelegramRangeReaderSendsNothingAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sent := make(chan struct{}, 4)
	api := tg.NewClient(telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
		sent <- struct{}{}
		return context.Canceled
	}))
	reader := newTelegramRangeReader(ctx, cancel, 4, 4)
	if err := reader.fill(ctx, api, &tg.InputDocumentFileLocation{}, 0, 4*telegramReadChunk, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("fill() error = %v, want context.Canceled", err)
	}
	select {
	case <-sent:
		t.Fatal("a cancelled read-ahead still sent a request")
	case <-time.After(50 * time.Millisecond):
	}
}

// rclone reads a film as ranges of 4 MiB that start on a block, which must not cost a fifth request.
func TestRangesOnBlocksCostOneRequestPerBlock(t *testing.T) {
	const ranges, length = 8, 4 * telegramReadChunk
	inSim(t, ranges*length, 1, DownloadClientPoolConfig{}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		sim.bots[0].burst, sim.bots[0].tokens = 1<<40, 1<<40
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		for i := range int64(ranges) {
			reader, err := session.OpenRange(t.Context(), RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Offset: i * length, Length: length})
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(reader)
			_ = reader.Close()
			if err != nil || !bytes.Equal(got, sim.source[i*length:(i+1)*length]) {
				t.Fatalf("range %d: %d bytes, error %v", i, len(got), err)
			}
		}
		if want := ranges*4 + 1; sim.bots[0].sent != want {
			t.Errorf("upload.getFile = %d, want %d: one per block and one for the start of the file", sim.bots[0].sent, want)
		}
	})
}

func TestRangesGiveTheSourceAtEveryOffset(t *testing.T) {
	const kib, block, size = 1024, telegramReadChunk, 5*telegramReadChunk + 777
	plain := make([]byte, size)
	rand.NewChaCha8([32]byte{16}).Read(plain)
	cipher, err := contentcrypto.NewCipher("key", "salt")
	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := cipher.EncryptData(bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := io.ReadAll(encrypted)
	if err != nil {
		t.Fatal(err)
	}
	offsets := []int64{0, 1, 4 * kib, 64 * kib, 128 * kib, size - 1}
	for i := range int64(5) {
		offsets = append(offsets, (i+1)*block-64*kib, (i+1)*block-1, (i+1)*block, (i+1)*block+1)
	}
	for _, source := range [][]byte{plain, stored} {
		inSim(t, 0, 2, DownloadClientPoolConfig{StreamBots: 2}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			sim.source = source
			session, err := pool.OpenDownloadSession(t.Context(), 7)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			open := func(ctx context.Context, offset, length int64) (io.ReadCloser, error) {
				return session.OpenRange(ctx, RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Offset: offset, Length: length})
			}
			if len(source) != size {
				inner := open
				open = func(ctx context.Context, offset, length int64) (io.ReadCloser, error) {
					return cipher.DecryptDataSeek(ctx, inner, offset, length)
				}
			}
			for _, offset := range offsets {
				for _, length := range []int64{1, 128 * kib, block, 4 * block, size} {
					length = min(length, size-offset)
					reader, err := open(t.Context(), offset, length)
					if err != nil {
						t.Fatal(err)
					}
					got, err := io.ReadAll(reader)
					_ = reader.Close()
					if err != nil || sha256.Sum256(got) != sha256.Sum256(plain[offset:offset+length]) {
						t.Errorf("stored size %d, offset %d, length %d: %d other bytes, error %v", len(source), offset, length, len(got), err)
					}
				}
			}
		})
	}
}
