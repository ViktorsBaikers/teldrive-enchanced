package telegramstore

import (
	"context"
	"io"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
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
		pool.documents.cache = cache.NewMemoryCache(1 << 20)
		for _, bot := range sim.bots[:2] {
			bot.messageErr = tgerr.New(420, "FLOOD_WAIT_15")
		}
		elapsed, err := readSim(t, sim, pool, 0)
		if err != nil || elapsed > 5*time.Second {
			t.Fatalf("film after %s, %v; want it from the third bot", elapsed, err)
		}
	})
}

// A stream that keeps to what Telegram takes gets no flood wait and is not slower.
func TestStreamKeepsToTheRateOfItsAccounts(t *testing.T) {
	took, floods := map[int]time.Duration{}, map[int]int{}
	for _, rate := range []int{0, 4} { // Telegram takes 4 a second here
		inSim(t, 160*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
			for _, bot := range sim.bots {
				bot.gate.rate = rate
			}
			var err error
			if took[rate], err = readSim(t, sim, pool, 0); err != nil {
				t.Fatal(err)
			}
			for _, bot := range sim.bots {
				floods[rate] += bot.floods
			}
		})
	}
	if floods[4] != 0 || floods[0] == 0 || took[4] > took[0]*11/10 {
		t.Fatalf("flood waits %v, time %v", floods, took)
	}
}

// A bot that connects but serves no file must not get each new read of the film.
func TestReadsLeaveABotThatServesNoFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newSim(4*telegramReadChunk, 8)
		pool, err := NewDownloadClientPool(knowingLeaser{sim}, DownloadClientPoolConfig{StreamBots: 4}, cache.NewMemoryCache(1<<20))
		if err != nil {
			t.Fatal(err)
		}
		defer closeDownloadClientPool(t, pool)
		slow := 0
		for i := range 6 {
			if i == 1 {
				sim.bots[0].hang = "file"
			}
			start := time.Now()
			session, err := pool.OpenDownloadSession(WithDownloadMessage(t.Context(), simChannel, simMessage), 7)
			if err != nil {
				t.Fatal(err)
			}
			reader := openSimRange(t, session, 0)
			if got, err := io.ReadAll(reader); err != nil || !slices.Equal(got, sim.source) {
				t.Fatalf("read %d bytes, %v", len(got), err)
			}
			_ = reader.Close()
			_ = session.Close()
			if time.Since(start) > 5*time.Second {
				slow++
			}
			time.Sleep(time.Minute)
		}
		if slow != 1 {
			t.Fatalf("%d of 6 reads were slow, want only the first on the bot that fails", slow)
		}
	})
}

// The short reads of a mount are sessions of their own: together they keep to the rate too.
func TestSessionsShareTheRateOfTheirBot(t *testing.T) {
	inSim(t, 4*telegramReadChunk, 4, DownloadClientPoolConfig{StreamBots: 4}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		for _, bot := range sim.bots {
			bot.gate.rate = 4
		}
		if _, err := readSim(t, sim, pool, 0); err != nil {
			t.Fatal(err)
		}
		for range 10 {
			var reads sync.WaitGroup
			for range 6 {
				reads.Go(func() {
					if _, err := readSim(t, sim, pool, 0); err != nil {
						t.Error(err)
					}
				})
			}
			reads.Wait()
		}
		for _, bot := range sim.bots {
			if bot.floods > 0 {
				t.Errorf("bot %d met %d flood waits", bot.id, bot.floods)
			}
		}
	})
}

// A paused film gives its further bots back, and goes on when it is played again. It keeps its
// first bot, also when that one could serve nothing so far.
func TestPausedStreamGivesItsBotsBack(t *testing.T) {
	for _, wait := range []time.Duration{0, 30 * time.Second} {
		testPausedStream(t, wait)
	}
}

func testPausedStream(t *testing.T, firstWaits time.Duration) {
	inSim(t, 160*telegramReadChunk, 8, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
		for _, bot := range sim.bots {
			bot.gate.rate = 4
		}
		if _, err := readSim(t, sim, pool, 159*telegramReadChunk); err != nil { // now the waits of the first bot are known
			t.Fatal(err)
		}
		session, err := pool.OpenDownloadSession(t.Context(), 7)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		if firstWaits > 0 {
			sim.bots[0].gate.Note(tg.UploadGetFileRequestTypeID, firstWaits)
		}
		reader := openSimRange(t, session, 0)
		defer reader.Close()
		leases := func() int {
			synctest.Wait()
			sim.mu.Lock()
			defer sim.mu.Unlock()
			return sim.leases
		}
		got := make([]byte, 80*telegramReadChunk)
		if _, err := io.ReadFull(reader, got); err != nil {
			t.Fatal(err)
		}
		before := leases()
		time.Sleep(time.Minute)
		if after := leases(); before < 3 || after != 1 {
			t.Fatalf("bots of the stream = %d, after a minute of pause %d", before, after)
		}
		if accounts := session.(*gotdDownloadSession).accounts; !accounts.startsWith(session.(*gotdDownloadSession)) {
			t.Fatal("the stream gave its first bot back")
		}
		rest, err := io.ReadAll(reader)
		if err != nil || !slices.Equal(append(got, rest...), sim.source) {
			t.Fatalf("read %d bytes more, %v", len(rest), err)
		}
	})
}

func TestFactoryPacesTheDownloadsOfBots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		factory, err := NewFactory(FactoryConfig{AppID: 1, AppHash: "test", DownloadRate: 4})
		if err != nil {
			t.Fatal(err)
		}
		api := tg.NewClient(factory.wrapInvoker(55, telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error { return nil })))
		slot := &floodGateSlot{failFast: true}
		ctx := context.WithValue(t.Context(), floodGateSlotKey{}, slot)
		for i := range 2 {
			if factory.DownloadBusy(55) {
				t.Fatalf("busy after %d requests", i)
			}
			_, _ = api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}})
		}
		if !factory.PacesDownloads() || !factory.DownloadBusy(55) || slot.remaining() <= 0 || factory.LookupFlooded(55) {
			t.Fatal("the bot is not busy after the requests of half a second")
		}
		if slot.owner = true; slot.remaining() > 0 {
			t.Fatal("the rate of bots holds for the owner's account")
		}
	})
}
