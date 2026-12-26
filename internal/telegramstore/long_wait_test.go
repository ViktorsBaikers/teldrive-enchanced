package telegramstore

import (
	"context"
	"io"
	"regexp"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tgerr"
)

// Telegram can refuse one place of a file to every bot for more than a minute. The stream goes
// on as soon as it has the bytes again, and does not end before a client gives up after a minute.
func TestStreamWaitsForAChunkThatNoBotGets(t *testing.T) {
	const refused = 6 // the chunk
	for name, tt := range map[string]struct {
		fault, answer time.Duration
		log           []string
	}{
		"for 12 s": {12 * time.Second, 0, []string{"INFO msg=telegram.download_chunk_slow offset=6291456 .*tries=1[23] answers=\"regular Timeout 100ms x1[12], regular ok 100ms x1\" bots=1"}},
		"for 29 s": {29 * time.Second, 0, []string{"telegram.download_chunk_slow .*bots=1"}},
		"for 75 s": {75 * time.Second, 0, []string{
			"telegram.download_stream_account_dropped bot_id=101 accounts_left=1 waited=40.*answers=\"regular Timeout 100ms x3[0-9]\" bots=1",
			"telegram.download_chunk_slow .*waited=1m1.*bots=2",
		}},
		"for 75 s with late answers": {75 * time.Second, 5 * time.Second, []string{
			"telegram.download_stream_account_dropped .*regular Timeout 5s x[67].*bots=1",
			"telegram.download_chunk_slow .*regular Timeout 5s x1[1234].*bots=2",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			log := captureLog(t)
			inSim(t, 10*telegramReadChunk, 10, DownloadClientPoolConfig{StreamBots: 8}, func(t *testing.T, sim *simTelegram, pool *DownloadClientPool) {
				ends := time.Now().Add(tt.fault)
				for _, bot := range sim.bots {
					bot.retries, bot.fault = 10, func(ctx context.Context, offset int64) error {
						if offset/telegramReadChunk != refused || !time.Now().Before(ends) {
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
				if late := time.Since(ends); late < 0 || late > maxReadRetryDelay+tt.answer+2*simLatency {
					t.Errorf("the bytes came %s after Telegram had them", late)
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
		ctx, tries := noteTries(t.Context())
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
