package botgateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// markedBots notes when a failure was recorded.
type markedBots struct {
	eligibleBots
	mu    sync.Mutex
	marks []time.Time
}

func (d *markedBots) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.marks = append(d.marks, time.Now())
	return pgconn.CommandTag{}, nil
}

func nextBotRunner(t *testing.T, config telegramstore.FactoryConfig, ids ...int64) (*UploadAwareRunner, *markedBots) {
	t.Helper()
	config.AppID, config.AppHash = 1, "test"
	factory, err := telegramstore.NewFactory(config)
	if err != nil {
		t.Fatal(err)
	}
	db := &markedBots{eligibleBots: eligibleBots{ids: ids}}
	return &UploadAwareRunner{
		queries: sqlcgen.New(db), selector: &memoryBotSelector{}, cipher: new(secureblob.Cipher), factory: factory,
		fallback: telegramstore.ClientRunner{}, downloadBots: len(ids), flooded: factory.DownloadFlooded, uploadFlooded: factory.UploadFlooded,
	}, db
}

func TestRunGoesOnToTheNextBot(t *testing.T) {
	broken := errors.New("decrypt session")
	for _, operation := range []telegramstore.Operation{telegramstore.OperationUpload, telegramstore.OperationDownload} {
		for _, test := range []struct {
			name     string
			bots     []int64
			broken   int64 // the bots up to this one do not start
			work     error
			cancel   bool
			attempts int // each on another bot
			want     error
		}{
			{"healthy", []int64{101, 102}, 0, nil, false, 1, nil},
			{"first bot does not start", []int64{101, 102}, 101, nil, false, 2, nil},
			{"none starts", []int64{101, 102, 103, 104, 105}, 105, nil, false, 4, broken},
			{"the only one does not start", []int64{101}, 101, nil, false, 1, broken},
			{"the work fails", []int64{101, 102}, 0, broken, false, 1, broken},
			{"the caller has gone", []int64{101, 102}, 101, nil, true, 1, broken},
		} {
			t.Run(string(operation)+"/"+test.name, func(t *testing.T) {
				runner, _ := nextBotRunner(t, telegramstore.FactoryConfig{}, test.bots...)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var attempts []int64
				runner.runBotFunc = func(ctx context.Context, _ int64, bot *sqlcgen.Bot, _ int, fn func(context.Context, *tg.Client) error) error {
					attempts = append(attempts, bot.BotID)
					if test.cancel {
						cancel()
					}
					if bot.BotID <= test.broken {
						return broken
					}
					return fn(ctx, nil)
				}
				works := 0
				err := runner.Run(ctx, 1001, operation, func(context.Context, *tg.Client) error { works++; return test.work })
				slices.Sort(attempts)
				if !errors.Is(err, test.want) || len(slices.Compact(slices.Clone(attempts))) != test.attempts || len(attempts) != test.attempts || works > 1 {
					t.Fatalf("Run() = %v on bots %v with %d works, want %v on %d", err, attempts, works, test.want, test.attempts)
				}
			})
		}
	}
}

// gotd goes on connecting for minutes. An upload waits for that only on its last bot.
func TestUploadLeavesAnUnreachableBot(t *testing.T) {
	const patience = 1500 * time.Millisecond
	for _, bots := range [][]int64{{101}, {101, 102}} {
		// The time that the machine needs for a refused dial does not count in the bubble.
		synctest.Test(t, func(t *testing.T) {
			runner, db := nextBotRunner(t, telegramstore.FactoryConfig{Proxy: "socks5://127.0.0.1:1", DialTimeout: 50 * time.Millisecond}, bots...)
			ctx, cancel := context.WithTimeout(t.Context(), patience)
			defer cancel()
			started := time.Now()
			if err := runner.Run(ctx, 1001, telegramstore.OperationUpload, func(context.Context, *tg.Client) error { return nil }); err == nil {
				t.Fatal("upload without a connection")
			}
			if len(db.marks) != len(bots) || db.marks[len(bots)-1].Sub(started) < patience {
				t.Fatalf("%d bots: failures recorded %v after %s", len(bots), db.marks, started)
			}
			if len(bots) > 1 && db.marks[0].Sub(started) > patience/2 {
				t.Fatalf("the first bot failed after %s", db.marks[0].Sub(started))
			}
		})
	}
}
