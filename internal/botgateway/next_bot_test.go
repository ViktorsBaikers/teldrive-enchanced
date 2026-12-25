package botgateway

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/sync/errgroup"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// markedBots notes when a failure was recorded, and lists the bots without one.
type markedBots struct {
	eligibleBots
	token  []byte
	mu     sync.Mutex
	listed int
	marks  []time.Time
	paused map[int64]bool
}

func (d *markedBots) Query(context.Context, string, ...any) (pgx.Rows, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.listed++
	return &botRows{ids: slices.DeleteFunc(slices.Clone(d.ids), func(id int64) bool { return d.paused[id] }), token: d.token}, nil
}

func (d *markedBots) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if strings.Contains(sql, "MarkBotFailure") {
		d.marks = append(d.marks, time.Now())
		d.pause(args[2].(int64))
	}
	return pgconn.NewCommandTag("UPDATE 1"), nil // else no session is stored
}

func (d *markedBots) pause(botID int64) {
	if d.paused == nil {
		d.paused = make(map[int64]bool)
	}
	d.paused[botID] = true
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

// gotd goes on connecting for minutes. An upload waits for that only on its last bot, and
// backs no other one off: that none can connect says nothing about a bot.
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
			if db.listed != len(bots) || len(db.marks) != 1 || db.marks[0].Sub(started) < patience {
				t.Fatalf("%d bots: chosen %d times, failures recorded %v after %s, want only that of the last bot at the end", len(bots), db.listed, db.marks, started)
			}
		})
	}
}

// The other bots are gone when an upload that could not connect asks for the next one.
func TestUploadWithoutAnotherBotWaitsForTheNetwork(t *testing.T) {
	for _, test := range []struct {
		name            string
		paused, flooded bool // the second bot
		want            []int64
	}{
		{"backed off", true, false, []int64{101, 101}},
		{"has to wait before the next part", false, true, []int64{101, 102}},
	} {
		t.Run(test.name, func(t *testing.T) {
			runner, db := nextBotRunner(t, telegramstore.FactoryConfig{}, 101, 102)
			runner.selector = firstBot{}
			var attempts []int64
			runner.uploadFlooded = func(botID int64) bool { return test.flooded && len(attempts) > 0 && botID == 102 }
			runner.runBotFunc = func(ctx context.Context, _ int64, bot *sqlcgen.Bot, _ int, fn func(context.Context, *tg.Client) error) error {
				if attempts = append(attempts, bot.BotID); len(attempts) > 1 {
					return fn(ctx, nil)
				}
				if test.paused {
					db.pause(102)
				}
				return errMaybeNetwork
			}
			err := runner.Run(t.Context(), 1001, telegramstore.OperationUpload, func(context.Context, *tg.Client) error { return nil })
			if err != nil || !slices.Equal(attempts, test.want) || len(db.marks) > 0 {
				t.Fatalf("Run() = %v on bots %v with %d failures recorded, want bots %v", err, attempts, len(db.marks), test.want)
			}
		})
	}
}

type firstBot struct{}

func (firstBot) Next(context.Context, int64, telegramstore.Operation) (uint64, error) { return 0, nil }

// Uploads run against a server that refuses connections for a while.
func TestUploadsWhileConnectionsAreRefused(t *testing.T) {
	start := func(t *testing.T) (*loginServer, *markedBots, func(int) error) {
		server, runner, bot := startLoginServer(t)
		db := &markedBots{eligibleBots: eligibleBots{ids: []int64{101, 102}}, token: bot().TokenCiphertext}
		runner.queries, runner.selector, runner.fallback = sqlcgen.New(db), firstBot{}, telegramstore.ClientRunner{}
		runner.flooded, runner.uploadFlooded = runner.factory.DownloadFlooded, runner.factory.UploadFlooded
		t.Cleanup(func() { // the open clients would stay for warmIdle
			runner.load.mu.Lock()
			defer runner.load.mu.Unlock()
			for _, client := range runner.load.idle {
				client.cancel(nil)
			}
		})
		return server, db, func(uploads int) error {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var group errgroup.Group
			for range uploads {
				group.Go(func() error {
					return runner.Run(ctx, 1001, telegramstore.OperationUpload, func(ctx context.Context, api *tg.Client) error {
						_, err := api.UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
						return err
					})
				})
			}
			return group.Wait()
		}
	}
	refuse := func(server *loginServer, refuses func() bool) { server.refuses.Store(&refuses) }
	t.Run("all for two seconds", func(t *testing.T) {
		server, db, upload := start(t)
		back := time.Now().Add(2 * time.Second)
		refuse(server, func() bool { return time.Now().Before(back) })
		if err := upload(2); err != nil || len(db.marks) > 0 {
			t.Fatalf("uploads: %v with %d failures recorded, want none", err, len(db.marks))
		}
	})
	t.Run("only those of one bot", func(t *testing.T) {
		server, db, upload := start(t)
		refuse(server, func() bool { // from the choice of bot 101 until that of the next bot
			db.mu.Lock()
			defer db.mu.Unlock()
			return db.listed%2 == 1
		})
		if err := upload(1); err != nil || len(db.marks) > 0 {
			t.Fatalf("first upload: %v with %d failures recorded: the network may have come back between the two bots", err, len(db.marks))
		}
		if err := upload(1); err != nil || db.listed != 4 || len(db.marks) != 1 || !db.paused[101] {
			t.Fatalf("second upload: %v, %d bots chosen, failures of %v recorded, want that of bot 101", err, db.listed, db.paused)
		}
	})
	t.Run("all while the other bot has a client", func(t *testing.T) {
		server, db, upload := start(t)
		if err := upload(1); err != nil {
			t.Fatal(err)
		}
		refuse(server, func() bool { return true })
		if err := upload(1); err != nil || len(db.marks) > 0 {
			t.Fatalf("upload: %v with %d failures recorded, want none", err, len(db.marks))
		}
	})
}
