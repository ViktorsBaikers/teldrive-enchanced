//go:build integration

package app

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/backup"
	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	testpostgres "github.com/tgdrive/teldrive/v2/internal/testutil/postgres"
)

func TestWorkersStayOffAfterRestore(t *testing.T) {
	db := testpostgres.New(t)
	checkWorkersStayOff(t, db.URL, db.Pool)
}

// checkWorkersStayOff sees a running worker client by its row in river_leader.
func checkWorkersStayOff(t *testing.T, url string, pool *pgxpool.Pool) {
	ctx := t.Context()
	if _, err := pool.Exec(ctx, "INSERT INTO teldrive.restore_hold (copied_at) VALUES (now()) ON CONFLICT DO NOTHING; DELETE FROM teldrive.river_leader"); err != nil {
		t.Fatal(err)
	}
	leaders := func(wait time.Duration) (count int) {
		cfg := config.Default()
		cfg.Database.URL = url
		cfg.HTTP.Address = "127.0.0.1:0"
		cfg.Telegram.AppID, cfg.Telegram.AppHash = 12345, "telegram-app-hash"
		cfg.Security.SigningKey = "0123456789abcdef0123456789abcdef"
		cfg.Security.DataKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
		application, err := New(ctx, cfg, Dependencies{Storage: struct{ telegramstore.Storage }{}, Authenticator: shutdownAuthenticator{}, Version: "integration"})
		if err != nil {
			t.Fatal(err)
		}
		runCtx, stop := context.WithCancel(ctx)
		served := make(chan error, 1)
		go func() { served <- application.Run(runCtx) }()
		for deadline := time.Now().Add(wait); count == 0 && time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM teldrive.river_leader").Scan(&count); err != nil {
				t.Fatal(err)
			}
		}
		stop()
		if err := <-served; err != nil {
			t.Fatal(err)
		}
		return count
	}
	if count := leaders(5 * time.Second); count != 0 {
		t.Fatal("the workers run in a restored database")
	}
	if hold, err := backup.ReleaseWorkers(ctx, pool); err != nil || hold == nil {
		t.Fatalf("release = %+v, %v", hold, err)
	}
	if count := leaders(20 * time.Second); count != 1 {
		t.Fatal("the workers stay off after the release")
	}
}
