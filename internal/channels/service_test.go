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
