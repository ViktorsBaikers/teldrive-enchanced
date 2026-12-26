//go:build integration

package channels_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/channels"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestChannelStaysUntilTheWorkersAreReleased(t *testing.T) {
	checkChannelStays(t, testpostgres.New(t).Pool)
}

func checkChannelStays(t *testing.T, pool *pgxpool.Pool) {
	ctx := t.Context()
	seedChannelOwner(t, pool, 1001)
	insertChannel(t, pool, 1001, 9999, false)
	if _, err := pool.Exec(ctx, "INSERT INTO restore_hold(copied_at) VALUES (now())"); err != nil {
		t.Fatal(err)
	}
	creator := &fakeCreator{}
	service := channels.NewService(pool, creator, channels.Config{PartLimit: 100})
	if err := service.Delete(ctx, 1001, 9999); !errors.Is(err, lifecycle.ErrWorkersHeld) || creator.deleteCalls() != 0 {
		t.Fatalf("Delete() = %v after %d remote deletes", err, creator.deleteCalls())
	}
	if _, err := pool.Exec(ctx, "DELETE FROM restore_hold"); err != nil {
		t.Fatal(err)
	}
	if err := service.Delete(ctx, 1001, 9999); err != nil || creator.deleteCalls() != 1 {
		t.Fatalf("Delete() after the release = %v after %d remote deletes", err, creator.deleteCalls())
	}
}
