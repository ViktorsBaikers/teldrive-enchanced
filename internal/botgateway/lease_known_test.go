package botgateway

import (
	"reflect"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

func TestWithoutLookup(t *testing.T) {
	const none = 0
	for name, test := range map[string]struct {
		known, busy, flooded, limited, used []int64
		paced                               bool
		want                                []int64
	}{
		"nobody knows it":                                           {want: []int64{101, 102, 103, 104}},
		"one knows it":                                              {known: []int64{103}, want: []int64{103}},
		"all that know it are busy":                                 {known: []int64{103}, busy: []int64{103}, want: []int64{101, 102, 104}},
		"leased to paused films, with a rate":                       {known: []int64{103}, busy: []int64{103}, paced: true, want: []int64{103}},
		"busy, and lookups are limited":                             {known: []int64{103}, busy: []int64{103}, limited: []int64{101, 102}, want: []int64{104}},
		"busy, and one other bot may not look up":                   {known: []int64{103}, busy: []int64{103}, limited: []int64{101}, want: []int64{102, 104}},
		"waits for getFile":                                         {known: []int64{103}, flooded: []int64{103}, want: []int64{101, 102, 104}},
		"waits for getFile, lookups limited":                        {known: []int64{103}, flooded: []int64{103}, limited: []int64{101, 102}, want: []int64{104}},
		"nobody knows it, lookups limited":                          {limited: []int64{101, 102}, want: []int64{103, 104}},
		"nobody knows it, all lookups limited":                      {limited: []int64{101, 102, 103, 104}, want: []int64{101, 102, 103, 104}},
		"busy, and no other bot may look up":                        {known: []int64{103}, busy: []int64{103}, limited: []int64{101, 102, 104}, want: []int64{103}},
		"waits for getFile, no other bot may look up":               {known: []int64{103}, flooded: []int64{103}, limited: []int64{101, 102, 104}, want: []int64{103}},
		"further one that knows it":                                 {known: []int64{101, 103}, used: []int64{101}, want: []int64{103}},
		"further one, lookups limited, the used one waits":          {known: []int64{101}, used: []int64{101}, flooded: []int64{101}, limited: []int64{102, 103}, want: []int64{104}},
		"further one, lookups limited, the used one failed":         {known: []int64{101}, used: []int64{101}, limited: []int64{102, 103}, want: []int64{104}},
		"further one, lookups limited, the one that knows it waits": {known: []int64{103}, used: []int64{102}, flooded: []int64{103}, limited: []int64{101, 102}, want: []int64{104}},
		"further one after a refused lookup":                        {used: []int64{101}, limited: []int64{101}, want: []int64{102, 103, 104}},
		"further one, all others wait for file":                     {used: []int64{101}, flooded: []int64{102, 103, 104}, want: []int64{none}},
	} {
		t.Run(name, func(t *testing.T) {
			in := func(ids []int64) func(int64) bool {
				return func(id int64) bool { return slices.Contains(ids, id) }
			}
			runner := &UploadAwareRunner{lookupFlooded: in(test.limited), flooded: in(test.flooded), paced: test.paced}
			runner.load.connections = map[int64]int{}
			for _, id := range test.busy {
				runner.load.connections[id] = 4
			}
			var bots, ready []*sqlcgen.Bot
			for _, id := range []int64{101, 102, 103, 104} {
				if slices.Contains(test.used, id) {
					continue
				}
				bots = append(bots, &sqlcgen.Bot{BotID: id})
				if !slices.Contains(test.flooded, id) {
					ready = append(ready, bots[len(bots)-1])
				}
			}
			var got []int64
			for _, bot := range runner.withoutLookup(bots, ready, test.used, in(test.known)) {
				got = append(got, bot.BotID)
			}
			if got == nil {
				got = []int64{none}
			}
			if !slices.Equal(got, test.want) {
				t.Fatalf("bots = %v, want %v", got, test.want)
			}
		})
	}
}

// Through the real runner: the bot that knows the document gets each read, whatever the rotation says.
func TestLeaseTheBotThatKnowsTheDocument(t *testing.T) {
	factory, err := telegramstore.NewFactory(telegramstore.FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	runner := &UploadAwareRunner{
		queries: sqlcgen.New(eligibleBots{ids: []int64{101, 102, 103, 104}}), selector: &memoryBotSelector{},
		cipher: new(secureblob.Cipher), factory: factory, fallback: telegramstore.ClientRunner{}, downloadBots: 4,
		flooded: factory.DownloadBusy, lookupFlooded: factory.LookupFlooded,
	}
	for range 5 {
		ctx := telegramstore.WithKnowsDocument(t.Context(), func(id int64) bool { return id == 103 })
		lease, err := runner.LeaseAccount(ctx, 1001, telegramstore.OperationDownload, 4)
		if err != nil || lease.AccountID() != 103 {
			t.Fatalf("lease = %v, %v, want bot 103", lease, err)
		}
		lease.Release()
	}
}

func TestNewRunnerAsksTheFactoryForWaits(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), "postgres://test@127.0.0.1:1/test?sslmode=disable") // connects lazily
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	factory, err := telegramstore.NewFactory(telegramstore.FactoryConfig{AppID: 1, AppHash: "test", DownloadRate: 15})
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewUploadAwareRunner(pool, new(secureblob.Cipher), factory, telegramstore.ClientRunner{}, 4)
	if err != nil {
		t.Fatal(err)
	}
	same := func(a, b func(int64) bool) bool {
		return a != nil && reflect.ValueOf(a).Pointer() == reflect.ValueOf(b).Pointer()
	}
	if !runner.paced || !same(runner.flooded, factory.DownloadBusy) || !same(runner.lookupFlooded, factory.LookupFlooded) || !same(runner.uploadFlooded, factory.UploadFlooded) {
		t.Fatal("the runner does not ask the factory which bots must wait")
	}
}
