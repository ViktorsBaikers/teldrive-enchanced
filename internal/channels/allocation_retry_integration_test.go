//go:build integration

package channels_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/channels"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

// finishingCreator fails to add the bots refusals times. during runs while a channel is being made.
type finishingCreator struct {
	fakeCreator
	refusals atomic.Int32
	during   func(channelID int64)
}

func (f *finishingCreator) Create(ctx context.Context, userID int64, name string) (channels.RemoteChannel, error) {
	remote, err := f.fakeCreator.Create(ctx, userID, name)
	if err != nil {
		return remote, err
	}
	return f.Finish(ctx, userID, remote.ID)
}

func (f *finishingCreator) Finish(_ context.Context, _, channelID int64) (channels.RemoteChannel, error) {
	if f.during != nil {
		f.during(channelID)
	}
	remote := channels.RemoteChannel{ID: channelID, Name: "storage"}
	if f.refusals.Add(-1) >= 0 {
		return remote, errors.New("bot refused")
	}
	return remote, nil
}

func TestWaitingUploadsGoOnWithOneUnfinishedChannel(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &finishingCreator{fakeCreator: fakeCreator{nextID: 9100}}
	creator.refusals.Store(3)
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})
	var failed atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if id, err := svc.Resolve(context.Background(), 1001, 0); err != nil {
				failed.Add(1)
			} else if id != 9101 {
				t.Errorf("Resolve() = %d, want 9101", id)
			}
		})
	}
	wg.Wait()
	if creator.createCalls() != 1 || failed.Load() != 3 {
		t.Fatalf("created %d channels with %d failed uploads, want 1 and 3", creator.createCalls(), failed.Load())
	}
}

func TestUnfinishedChannelThatTheOwnerRegisteredIsSelected(t *testing.T) {
	db := testpostgres.New(t)
	seedChannelOwner(t, db.Pool, 1001)
	insertChannel(t, db.Pool, 1001, 9001, true)
	insertStoredPart(t, db.Pool, 1001, 9001, 1)
	creator := &finishingCreator{fakeCreator: fakeCreator{nextID: 9100}}
	creator.refusals.Store(1)
	svc := channels.NewService(db.Pool, creator, channels.Config{PartLimit: 1, AutoCreate: true})
	if _, err := svc.Resolve(t.Context(), 1001, 0); err == nil {
		t.Fatal("Resolve() succeeded without the bots")
	}
	if _, err := svc.Sync(t.Context(), 1001, []channels.RemoteChannel{{ID: 9101, Name: "found"}}); err != nil {
		t.Fatal(err)
	}
	if id, err := svc.Resolve(t.Context(), 1001, 0); err != nil || id != 9101 || creator.createCalls() != 1 {
		t.Fatalf("Resolve() = %d, %v after %d creations, want 9101 after 1", id, err, creator.createCalls())
	}
	var selected int64
	if err := db.Pool.QueryRow(t.Context(), "SELECT channel_id FROM channels WHERE user_id=1001 AND selected").Scan(&selected); err != nil || selected != 9101 {
		t.Fatalf("selected channel = %d, %v", selected, err)
	}
}
