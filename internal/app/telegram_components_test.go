package app

import (
	"context"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/config"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
)

func TestBuildTelegramComponentsPassesDownloadPoolOptions(t *testing.T) {
	// pgxpool connects lazily; nothing listens on port 1 and nothing queries it.
	db, err := pgxpool.New(t.Context(), "postgres://test@127.0.0.1:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cipher, err := secureblob.New("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Telegram.DownloadClientPool = true
	cfg.Telegram.DownloadReadParallel = 4
	cfg.Telegram.DownloadPoolConnections = 8
	cfg.Telegram.DownloadStreamBots = 3
	cfg.Telegram.DownloadClientIdleTimeout = 30 * time.Second
	components, err := buildTelegramComponents(cfg, db, cipher, slog.New(slog.DiscardHandler), nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := components.downloadClients.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	poolConfig := reflect.ValueOf(components.downloadClients).Elem().FieldByName("config")
	for field, want := range map[string]int64{
		"PoolConnections": 8, "ReadParallel": 4, "StreamBots": 3, "IdleTimeout": int64(30 * time.Second),
	} {
		if got := poolConfig.FieldByName(field).Int(); got != want {
			t.Errorf("%s = %d, want %d", field, got, want)
		}
	}
}

func TestRemoteTelegramFactoryMediaOnly(t *testing.T) {
	for _, test := range []struct{ pool, option, want bool }{{true, true, true}, {true, false, false}, {false, true, false}} {
		cfg := config.Default()
		cfg.Telegram.DownloadClientPool, cfg.Telegram.DownloadMediaOnly = test.pool, test.option
		factory, err := newRemoteTelegramFactory(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		factoryConfig := reflect.ValueOf(factory).Elem().FieldByName("config")
		if got := factoryConfig.FieldByName("DownloadMediaOnly").Bool(); got != test.want {
			t.Errorf("client pool %t, option %t: media-only reads = %t, want %t", test.pool, test.option, got, test.want)
		}
		if got := factoryConfig.FieldByName("DownloadRate").Int(); got != 10 {
			t.Errorf("requests of a bot in a second = %d", got)
		}
		if got := factoryConfig.FieldByName("UploadMediaOnly").Bool(); got != test.option {
			t.Errorf("client pool %t, option %t: media-only uploads = %t", test.pool, test.option, got)
		}
	}
}
