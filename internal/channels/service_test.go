package channels

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestResolveManyHonorsCanceledContextWhileLockHeld(t *testing.T) {
	svc := NewService(nil, nil, Config{})
	release, err := svc.acquireAllocationLock(context.Background(), 1001)
	if err != nil {
		t.Fatalf("acquireAllocationLock() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.ResolveMany(ctx, 1001, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("ResolveMany() error = %v, want context.Canceled", err)
	}

	release()
	svc.allocationMu.Lock()
	defer svc.allocationMu.Unlock()
	if len(svc.allocationLocks) != 0 {
		t.Fatalf("allocation lock entries = %d, want 0 after release", len(svc.allocationLocks))
	}
}

func TestNearlyFullPartsRoundsUpAndDoesNotOverflow(t *testing.T) {
	for limit, want := range map[int64]int64{1: 1, 5: 4, 7: 6, 100: 80, 500000: 400000, 1 << 62: 1<<62/100*80 + 4} {
		if got := nearlyFullParts(limit); got != want {
			t.Errorf("nearlyFullParts(%d) = %d, want %d", limit, got, want)
		}
	}
}

func TestLastFillDoesNotWaitForACount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := NewService(nil, nil, Config{})
		var counts atomic.Int64
		var failure error
		count := func(ctx context.Context, _ int64) (Fill, error) {
			time.Sleep(time.Second)
			return Fill{UsedParts: counts.Add(1)}, errors.Join(failure, ctx.Err())
		}
		settle := func() {
			time.Sleep(2 * time.Second)
			synctest.Wait()
		}
		ask := func() *Fill {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel() // the request ends before the count
			return svc.lastFill(ctx, 7, count)
		}
		for range 3 {
			if fill := ask(); fill != nil {
				t.Fatalf("lastFill() = %+v before the first count", fill)
			}
		}
		settle()
		if fill := ask(); fill == nil || fill.UsedParts != 1 || counts.Load() != 1 {
			t.Fatalf("lastFill() = %+v after %d counts, want the first", fill, counts.Load())
		}
		settle()
		failure = errors.New("database is away")
		if fill := ask(); fill.UsedParts != 2 {
			t.Fatalf("lastFill() = %+v, want the second count", fill)
		}
		settle()
		if fill := ask(); fill.UsedParts != 2 {
			t.Fatalf("lastFill() = %+v after a failed count, want the last good one", fill)
		}
		settle()
	})
}
