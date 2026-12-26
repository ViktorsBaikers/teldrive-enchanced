package telegramstore

import (
	"context"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/tgerr"

	"github.com/tgdrive/teldrive/v2/internal/cache"
)

// knowingLeaser takes a bot that knows the document, as the bot runner does.
type knowingLeaser struct{ *simTelegram }

func (l knowingLeaser) LeaseAccount(ctx context.Context, userID int64, operation Operation, connections int, used ...int64) (AccountLease, error) {
	if knows := KnowsDocument(ctx); knows != nil && operation == OperationDownload {
		for _, bot := range l.bots {
			if !knows(bot.id) && slices.ContainsFunc(l.bots, func(other *simBot) bool { return knows(other.id) && !slices.Contains(used, other.id) }) {
				used = append(slices.Clone(used), bot.id)
			}
		}
	}
	return l.simTelegram.LeaseAccount(ctx, userID, operation, connections, used...)
}

func TestReadsOfAFilmGoToTheBotThatKnowsIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newSim(4*telegramReadChunk, 4)
		pool, err := NewDownloadClientPool(knowingLeaser{sim}, DownloadClientPoolConfig{StreamBots: 4}, cache.NewMemoryCache(1<<20))
		if err != nil {
			t.Fatal(err)
		}
		defer closeDownloadClientPool(t, pool)
		read := func() {
			ctx := WithDownloadMessage(t.Context(), simChannel, simMessage)
			session, err := pool.OpenDownloadSession(ctx, 7)
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			reader := openSimRange(t, session, 0)
			defer reader.Close()
			if got, err := io.ReadAll(reader); err != nil || !slices.Equal(got, sim.source) {
				t.Fatalf("read %d bytes, %v", len(got), err)
			}
		}
		for range 6 {
			read()
			time.Sleep(3 * time.Second)
			for _, bot := range sim.bots { // by load alone the next read would go to another bot
				sim.load[bot.id] = bot.locates
			}
		}
		lookups := 0
		for _, bot := range sim.bots {
			lookups += bot.locates
		}
		if lookups != 1 {
			t.Fatalf("lookups = %d for 6 reads of one film, want 1", lookups)
		}
	})
}

// Telegram refuses the lookups of two bots for half a minute; the third may ask.
func TestStreamAsksAThirdBotWhenLookupsAreLimited(t *testing.T) {
	inSim(t, 4*telegramReadChunk, 3, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		for _, bot := range sim.bots[:2] {
			bot.messageErr = tgerr.New(420, "FLOOD_WAIT_29")
		}
		elapsed, err := readSim(t, sim, pool, 0)
		if err != nil || elapsed > 5*time.Second {
			t.Fatalf("film after %s, %v; want it from the third bot", elapsed, err)
		}
	})
}
