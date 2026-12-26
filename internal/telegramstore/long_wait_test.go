package telegramstore

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tgerr"
)

// Telegram can refuse one place of a file to every bot for more than a minute. The stream goes
// on as soon as it has the bytes again, and does not end before a client gives up after a minute.
func TestStreamWaitsForAChunkThatNoBotGets(t *testing.T) {
	const refused = 6 // the first chunk of the place, which goes on to the end of the file
	for name, tt := range map[string]struct {
		fault, answer time.Duration
		log           []string
	}{
		"for 12 s": {12 * time.Second, 0, []string{"INFO msg=telegram.download_chunk_slow message_id=5 part_offset=6291456 .*tries=1[23] answers=\"regular Timeout 100ms x1[12], regular ok 100ms x1\" bots=1"}},
		"for 29 s": {29 * time.Second, 0, []string{"telegram.download_chunk_slow .*bots=1"}},
		"for 75 s": {75 * time.Second, 0, []string{
			"telegram.download_stream_account_dropped bot_id=101 accounts_left=1 waited=40.*answers=\"regular Timeout 100ms x(6|3[0-9])\" bots=1",
			"telegram.download_chunk_slow .*waited=1m1.*bots=2",
		}},
		"for 75 s with late answers": {75 * time.Second, 5 * time.Second, []string{
			"telegram.download_stream_account_dropped .*regular Timeout 5s x[4-8].*bots=1",
			"telegram.download_chunk_slow .*regular Timeout 5s x1[1234].*bots=2",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			log := captureLog(t)
			inSim(t, 10*telegramReadChunk, 10, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				ends := time.Now().Add(tt.fault)
				for _, bot := range sim.bots {
					bot.retries, bot.fault = 10, func(ctx context.Context, offset int64) error {
						if offset/telegramReadChunk < refused || !time.Now().Before(ends) {
							return nil
						}
						if err := sleepContext(ctx, tt.answer); err != nil {
							return err
						}
						return tgerr.New(-503, "Timeout")
					}
				}
				session, err := pool.OpenDownloadSession(t.Context(), 7)
				if err != nil {
					t.Fatal(err)
				}
				defer session.Close()
				stream := openSimRange(t, session, 0)
				defer stream.Close()
				if _, err := io.CopyN(io.Discard, stream, refused*telegramReadChunk+1); err != nil {
					t.Fatalf("the stream ended after %s: %v", time.Since(ends)+tt.fault, err)
				}
				if late := time.Since(ends); late < 0 || late > awaitedRetryDelay+tt.answer+2*simLatency {
					t.Errorf("the bytes came %s after Telegram had them", late)
				}
				began := time.Now()
				if _, err := io.Copy(io.Discard, stream); err != nil || time.Since(began) > awaitedRetryDelay+tt.answer+4*simLatency {
					t.Errorf("the chunks behind it took %s, error %v", time.Since(began), err)
				}
			})
			for _, line := range tt.log {
				if !regexp.MustCompile(line).MatchString(log.String()) {
					t.Errorf("log = %s, want %s", log, line)
				}
			}
			if lines := strings.Count(log.String(), "download_chunk_slow"); lines != 1 {
				t.Errorf("%d lines about a slow chunk, want 1", lines)
			}
		})
	}
}

// The log tells over which route the answers came, also of a request that lost the race.
func TestChunkTriesNameTheRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.expect(api, 2, 20, fakeOpenTime)
		sim.answer = func(ctx context.Context, _ *fakeConn, _ bin.Decoder) error {
			<-ctx.Done()
			return ctx.Err()
		}
		ctx, tries := noteTries(t.Context(), nil)
		if _, err := readFrom(ctx, api, 2); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		answers := tries.attrs()[2].Value.String()
		if !strings.Contains(answers, "media_only unanswered 1s x1") || !strings.Contains(answers, "regular ok 0s x1") {
			t.Errorf("answers = %q", answers)
		}
	})
}

// Films that stand still at a place which Telegram refuses leave the bots their rate for a film
// that does not. A player has one connection for a film, a mount several.
func TestStuckStreamsLeaveTheRateToOthers(t *testing.T) {
	const refused, measured = 20, 30 * time.Second // chunks from the start of the file
	for _, tt := range []struct{ stuck, bots, chunks int }{{3, 1, 140}, {3, 2, 430}, {3, 4, 700}, {12, 2, 65}, {12, 3, 290}, {12, 4, 530}} {
		t.Run(fmt.Sprintf("%d stuck, %d bots", tt.stuck, tt.bots), func(t *testing.T) {
			captureLog(t)
			inSim(t, 80*telegramReadChunk, tt.bots, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				ctx, cancel := context.WithTimeout(t.Context(), measured)
				defer cancel()
				var asked atomic.Int32
				for _, bot := range sim.bots {
					bot.gate.rate, bot.retries, bot.burst, bot.tokens = 10, 10, 1e12, 1e12
					bot.fault = func(_ context.Context, offset int64) error {
						if offset/telegramReadChunk >= refused {
							return nil
						}
						asked.Add(1)
						return tgerr.New(-503, "Timeout")
					}
				}
				read := func(offset, length int64) (total int64) {
					for ctx.Err() == nil {
						session, err := pool.OpenDownloadSession(ctx, 7)
						if err != nil {
							return total
						}
						stream, err := session.OpenRange(ctx, RangeRequest{UserID: 7, ChannelID: simChannel, MessageID: simMessage, Offset: offset, Length: length})
						if err == nil {
							n, _ := io.Copy(io.Discard, stream)
							total += n
							_ = stream.Close()
						}
						_ = session.Close()
					}
					return total
				}
				var streams sync.WaitGroup
				for i := range int64(tt.stuck) {
					streams.Go(func() { read(i%4*4*telegramReadChunk, 4*telegramReadChunk) })
				}
				chunks := int(read(refused*telegramReadChunk, -1) / telegramReadChunk)
				streams.Wait()
				t.Logf("%.1f MiB/s beside the stuck streams, each with %.1f requests a second", float64(chunks)/measured.Seconds(), float64(asked.Load())/float64(tt.stuck)/measured.Seconds())
				if chunks < tt.chunks {
					t.Errorf("%d chunks, want %d", chunks, tt.chunks)
				}
			})
		})
	}
}
