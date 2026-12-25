package jobs

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tgdrive/teldrive/v2/internal/bots"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
)

// lostPartsDB has no bot and one lost part in each of three channels.
type lostPartsDB struct {
	sqlcgen.DBTX
	steps []string
}

type lostPartRows struct {
	pgx.Rows
	next, count int64
}

func (r *lostPartRows) Next() bool { r.next++; return r.next <= r.count }
func (r *lostPartRows) Scan(dest ...any) error {
	*dest[0].(*int64), *dest[1].(*int64), *dest[2].(*[]int64) = r.next, r.next, []int64{r.next}
	return nil
}
func (*lostPartRows) Close()     {}
func (*lostPartRows) Err() error { return nil }

func (db *lostPartsDB) Query(_ context.Context, query string, _ ...any) (pgx.Rows, error) {
	if strings.Contains(query, "ListLostParts") {
		db.steps = append(db.steps, "lost parts")
		return &lostPartRows{count: 3}, nil
	}
	db.steps = append(db.steps, "bots")
	return &lostPartRows{}, nil
}

func (db *lostPartsDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	db.steps = append(db.steps, "mark")
	return pgconn.CommandTag{}, nil
}

type unreachableLister struct {
	telegramstore.DocumentMessageLister
}

func (unreachableLister) DocumentsExist(ctx context.Context, _, channel int64, ids []int64) (map[int64]bool, error) {
	if channel < 3 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return map[int64]bool{ids[0]: true}, nil
}

func TestLostPartsWaitForTheBotsAndNotForAChannelWithoutAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, started := &lostPartsDB{}, time.Now()
		if err := (&BotHealthWorker{queries: sqlcgen.New(db), bots: &bots.Service{}, lister: unreachableLister{}}).Work(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		if want := []string{"bots", "lost parts", "mark"}; !slices.Equal(db.steps, want) || time.Since(started) != 2*lostPartsWait {
			t.Errorf("steps %v after %v, want %v after %v", db.steps, time.Since(started), want, 2*lostPartsWait)
		}
	})
}
