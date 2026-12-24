package botgateway

import (
	"context"
	"sync"
	"testing"

	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func (eligibleBots) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

// Two clients of one bot share its login key. Uploads keep away from the bots with a
// warm download client, and spread evenly over the others.
func TestUploadsPreferBotsWithoutClient(t *testing.T) {
	const bots = 16
	factory, err := telegramstore.NewFactory(telegramstore.FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int64, bots)
	for i := range ids {
		ids[i] = int64(101 + i)
	}
	runner := &UploadAwareRunner{
		queries: sqlcgen.New(eligibleBots{ids: ids}), selector: &memoryBotSelector{}, cipher: new(secureblob.Cipher),
		factory: factory, fallback: telegramstore.ClientRunner{}, downloadBots: bots, flooded: factory.DownloadFlooded, uploadFlooded: factory.UploadFlooded,
	}
	var mu sync.Mutex
	running, uploads := map[int64]int{}, map[int64]int{}
	runner.runBotFunc = func(ctx context.Context, _ int64, bot *sqlcgen.Bot, _ int, fn func(context.Context, *tg.Client) error) error {
		mu.Lock()
		running[bot.BotID]++
		mu.Unlock()
		defer func() { mu.Lock(); running[bot.BotID]--; mu.Unlock() }()
		return fn(telegramstore.WithClientID(ctx, bot.BotID), nil)
	}
	// upload runs waves of parts at once and returns the uploads per bot, and how many met another client.
	upload := func(waves, parts int) (map[int64]int, int) {
		clear(uploads)
		met := 0
		for range waves {
			var started, done sync.WaitGroup
			started.Add(parts)
			for range parts {
				done.Go(func() {
					if err := runner.RunPooled(t.Context(), 1001, telegramstore.OperationUpload, 8, func(ctx context.Context, _ *tg.Client) error {
						bot, _ := telegramstore.ClientID(ctx)
						mu.Lock()
						uploads[bot]++
						if running[bot] > 1 {
							met++
						}
						mu.Unlock()
						started.Done()
						started.Wait()
						return nil
					}); err != nil {
						t.Error(err)
					}
				})
			}
			done.Wait()
		}
		return uploads, met
	}
	warm, stop := context.WithCancel(t.Context())
	defer stop()
	var clients sync.WaitGroup
	// read starts warm clients on count further bots and returns their leases, which make them active.
	read := func(count int) (leases []telegramstore.AccountLease) {
		for range count {
			lease, err := runner.LeaseAccount(t.Context(), 1001, telegramstore.OperationDownload, 4)
			if err != nil {
				t.Fatal(err)
			}
			ready := make(chan struct{})
			clients.Go(func() {
				_ = lease.RunPooled(warm, 4, func(ctx context.Context, _ *tg.Client) error {
					close(ready)
					<-ctx.Done()
					return ctx.Err()
				})
			})
			<-ready
			leases = append(leases, lease)
		}
		return leases
	}
	spread := func(name string, uploads map[int64]int, over, least, most int) {
		t.Helper()
		for bot, count := range uploads {
			if count < least || count > most {
				t.Errorf("%s: bot %d got %d uploads, want %d to %d; all: %v", name, bot, count, least, most, uploads)
				return
			}
		}
		if len(uploads) != over {
			t.Errorf("%s: %d bots got uploads, want %d", name, len(uploads), over)
		}
	}

	readers := read(6)
	for _, lease := range readers[:3] {
		lease.Release() // these clients stay open, but idle
	}
	got, met := upload(100, 1)
	spread("one after the other", got, 10, 10, 10)
	if met != 0 {
		t.Errorf("%d uploads met another client", met)
	}
	got, met = upload(50, 8)
	spread("eight at a time", got, 10, 20, 60)
	if met != 0 {
		t.Errorf("%d of the parallel uploads met another client", met)
	}
	for _, lease := range append(readers, read(13)...) {
		lease.Release()
	}
	got, met = upload(160, 1)
	spread("every bot has a client", got, 16, 10, 10)
	if met != 160 {
		t.Errorf("%d of 160 uploads met a reader, want a reader on every bot", met)
	}
	stop()
	clients.Wait()
	got, _ = upload(160, 1)
	spread("after the readers", got, 16, 10, 10)
}

// A bot without a client may be reserved for a reader that is about to start one.
func TestReservedBotIsNotUnused(t *testing.T) {
	load := botLoad{clients: map[int64]int{101: 1}, connections: map[int64]int{102: 4}}
	if bot := load.acquire([]*sqlcgen.Bot{{BotID: 101}, {BotID: 102}}, 1, 8, true); bot.BotID != 101 {
		t.Fatalf("upload got bot %d, want the one with less work", bot.BotID)
	}
}
