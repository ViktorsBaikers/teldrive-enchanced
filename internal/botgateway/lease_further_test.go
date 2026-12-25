package botgateway

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/secureblob"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// eligibleBots answers every query with one row per bot ID.
type eligibleBots struct {
	sqlcgen.DBTX
	ids []int64
}

func (d eligibleBots) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return &botRows{ids: d.ids}, nil
}

type botRows struct {
	pgx.Rows
	ids   []int64
	token []byte
	row   int
}

func (r *botRows) Next() bool { r.row++; return r.row <= len(r.ids) }
func (r *botRows) Err() error { return nil }
func (r *botRows) Close()     {}
func (r *botRows) Scan(dest ...any) error {
	*dest[0].(*int64) = r.ids[r.row-1]
	if r.token != nil {
		*dest[2].(*[]byte) = r.token
	}
	return nil
}

func TestLeaseFurtherAccount(t *testing.T) {
	factory, err := telegramstore.NewFactory(telegramstore.FactoryConfig{AppID: 1, AppHash: "test"})
	if err != nil {
		t.Fatal(err)
	}
	var flooded int64
	runner := &UploadAwareRunner{
		queries: sqlcgen.New(eligibleBots{ids: []int64{101, 102, 103, 104}}), selector: &memoryBotSelector{},
		cipher: new(secureblob.Cipher), factory: factory, fallback: telegramstore.ClientRunner{}, downloadBots: 4,
		flooded: func(botID int64) bool { return flooded < 0 || botID == flooded },
	}
	lease := func(used ...int64) (int64, error) {
		t.Helper()
		got, err := runner.LeaseAccount(t.Context(), 1001, telegramstore.OperationDownload, 4, used...)
		if err != nil {
			return 0, err
		}
		return got.AccountID(), nil
	}
	want := func(id int64, used ...int64) {
		t.Helper()
		if got, err := lease(used...); err != nil || got != id {
			t.Fatalf("lease without %v = %d, %v, want %d", used, got, err, id)
		}
	}
	none := func(used ...int64) {
		t.Helper()
		if got, err := lease(used...); !errors.Is(err, telegramstore.ErrNoFurtherAccount) {
			t.Fatalf("lease without %v = %d, %v, want ErrNoFurtherAccount", used, got, err)
		}
	}

	flooded = 101
	runner.uploadFlooded = func(botID int64) bool { return botID != 101 }
	bot, _, err := runner.acquireBot(t.Context(), 1001, telegramstore.OperationUpload, 4)
	if err != nil || bot.BotID != 101 {
		t.Fatalf("upload got bot %+v, %v; want the one that may upload", bot, err)
	}
	runner.load.release(101, 4)
	runner.selector = &memoryBotSelector{}
	want(102) // also a first lease prefers a bot that need not wait
	runner.load.release(102, 4)
	flooded = 0
	want(102)
	want(103)
	// Two streams widen: neither gets a used bot, nor both the same one.
	want(101, 102)
	want(104, 103)
	if len(runner.load.connections) != 4 || runner.load.connections[101] != 4 {
		t.Fatalf("load = %v, want 4 on each bot", runner.load.connections)
	}
	runner.load.release(101, 4)
	runner.load.release(104, 4)

	// A bot in an upload.getFile flood wait cannot help.
	flooded = 103
	want(104, 101, 102)
	none(101, 102, 104)

	none(101, 102, 103, 104)
	flooded = -1
	if id, err := lease(); err != nil || id == 1001 {
		t.Fatalf("first lease while every bot waits = %d, %v, want a bot", id, err)
	}
	flooded = 0
	runner.logins.bots = map[userBot]*botLogin{{1001, 102}: {until: time.Now().Add(time.Minute)}, {7, 103}: {until: time.Now().Add(time.Minute)}}
	want(103, 101, 104) // 102 must not log in yet, and 103 only for another user
	none(101, 103, 104)
	runner.downloadBots = 0
	none(1001) // the user's own account reads; bots are not allowed
	want(1001)
}
