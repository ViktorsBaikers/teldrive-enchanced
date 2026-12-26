package channels

import (
	"context"
	"errors"
	"testing"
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
