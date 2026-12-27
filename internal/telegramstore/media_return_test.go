package telegramstore

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// silence keeps upload.getFile without an answer, while help.getConfig still gets one.
func silence(ctx context.Context, conn *fakeConn, output bin.Decoder) error {
	if _, file := output.(*fileAnswer); !file {
		return nil
	}
	return silentConn(ctx, conn, output)
}

// fallSilent lets three reads find out that the media-only connections do not answer.
func (s *mediaSim) fallSilent(api *tg.Client) {
	s.t.Helper()
	s.answer = silence
	s.fallSilentTogether(api)
	synctest.Wait()
}

func (s *mediaSim) fallSilentTogether(api *tg.Client) {
	for range mediaSilentRequests {
		if got, err := readFrom(s.t.Context(), api, 2); err != nil || got != 2 {
			s.t.Errorf("read = %d, %v", got, err)
		}
	}
}

// tries reads every second for a while. No read may wait, and none may be answered by the media-only
// addresses. It returns when they were opened again, in seconds.
func (s *mediaSim) tries(api *tg.Client, during time.Duration) (after []int) {
	s.t.Helper()
	started, asked := time.Now(), s.asked.Load()
	for time.Since(started) < during {
		s.expect(api, 2, 2, 0)
		synctest.Wait()
		if now := s.asked.Load(); now != asked {
			after, asked = append(after, int(time.Since(started).Seconds())), now
		}
		time.Sleep(time.Second)
	}
	return after
}

func TestMediaRouteComesBackSoonAfterSilence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := captureLog(t)
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.fallSilent(api)
		if tries := sim.tries(api, 8*time.Second); len(tries) != 0 {
			t.Errorf("tried again after %v s", tries)
		}
		sim.answer = nil
		time.Sleep(time.Second)
		sim.expect(api, 2, 2, 0) // does not wait for the probe
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)

		// It falls silent again at once: the next try comes later.
		sim.fallSilent(api)
		if tries := sim.tries(api, 16*time.Second); len(tries) != 0 {
			t.Errorf("tried again after %v s", tries)
		}
		sim.answer = nil
		time.Sleep(time.Second)
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)

		// After a long good time it is a new silence.
		time.Sleep(mediaRetry)
		sim.expect(api, 2, 20, 0)
		sim.fallSilent(api)
		time.Sleep(10 * time.Second)
		sim.answer = nil
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)
		if got := log.String(); strings.Count(got, "media_only_failed") != 3 || strings.Count(got, "account_id=42") != 6 || strings.Count(got, "media_only_restored") != 3 || strings.Count(got, "retry_in=8.3s") != 2 || strings.Count(got, "retry_in=16.6s") != 1 {
			t.Errorf("log = %s", got)
		}

		// Addresses that cannot be reached are another failure.
		sim.dial = refusedDial
		sim.media.killAll()
		synctest.Wait()
		sim.expect(api, 2, 2, 0)
		if got := log.String(); strings.Count(got, "retry_in=5m0s") != 1 {
			t.Errorf("log = %s", got)
		}
	})
}

// A server that answers other requests, but no file read, gets no reads back.
func TestMediaRouteStaysAwayWhileReadsGetNoAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := captureLog(t)
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.fallSilent(api)
		// Each try waits a minute for its answer, and the next one twice as long as the one before.
		if got, want := sim.tries(api, 25*time.Minute), []int{9, 86, 180, 307, 500, 809, 1118, 1427}; !slices.Equal(got, want) {
			t.Errorf("tried again after %v s, want %v", got, want)
		}
		if opened, closed := sim.opened.Load(), sim.closed.Load(); opened != closed {
			t.Errorf("%d pools opened, %d closed", opened, closed)
		}
		if got := log.String(); strings.Count(got, "media_only_failed") != 1 || strings.Contains(got, "media_only_restored") {
			t.Errorf("log = %s", got)
		}
	})
}

func TestMediaRouteProbeIsSmallAndAnyAnswerCounts(t *testing.T) {
	for name, answer := range map[string]error{"content": nil, "flood": tgerr.New(420, "FLOOD_WAIT_1"), "expired": tgerr.New(400, "FILE_REFERENCE_EXPIRED")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(4)
				defer closePool()
				sim.warm(api, 2)
				sim.fallSilent(api)
				sim.answer = nil
				gate := sim.factory.floodGate(42)
				gate.rate = 100
				var probes []int
				var sent float64
				sim.probed = func(_ context.Context, _ *fakeConn, read *tg.UploadGetFileRequest) error {
					gate.recover()
					probes, sent = append(probes, read.Limit), gate.spent
					return answer
				}
				before := metricSamples(t, "teldrive_telegram_download_requests_total")
				time.Sleep(10 * time.Second)
				gate.recover()
				sim.expect(api, 2, 2, 0)
				time.Sleep(fakeOpenTime)
				synctest.Wait()
				if flooded := sim.factory.DownloadFlooded(42); flooded != (name == "flood") {
					t.Errorf("the account has to wait: %t", flooded)
				}
				sim.probed = nil
				time.Sleep(2 * time.Second)
				sim.expect(api, 2, 20, 0)
				const counted = `teldrive_telegram_download_requests_total{route="media_only"}`
				if got := metricSamples(t, "teldrive_telegram_download_requests_total")[counted] - before[counted]; got != 2 {
					t.Errorf("media-only requests = %v, want the probe and the read", got)
				}
				if !slices.Equal(probes, []int{telegramReadAlign}) || sent != 1 {
					t.Errorf("probes of %v bytes, %v counted in the rate", probes, sent)
				}
			})
		})
	}
}

// readAt reads a chunk at an offset, over the media-only addresses if want is 20.
func (s *mediaSim) readAt(api *tg.Client, offset int64, want byte) {
	s.t.Helper()
	result, err := api.UploadGetFile(withDocumentDC(s.t.Context(), 2), &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Offset: offset, Limit: telegramReadChunk})
	if err != nil || result.(*tg.UploadFile).Bytes[0] != want {
		s.t.Errorf("read at %d = %v, %v, want %d", offset, result, err, want)
	}
}

func TestMediaRouteComesBackWhenOnePlaceStaysSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bad = 7 * telegramReadChunk
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.probed = func(ctx context.Context, conn *fakeConn, read *tg.UploadGetFileRequest) error {
			if read.Offset == bad {
				return silentConn(ctx, conn, nil)
			}
			return nil
		}
		for range mediaSilentRequests {
			sim.readAt(api, bad, 2)
		}
		time.Sleep(10 * time.Second)
		sim.readAt(api, 0, 2)
		time.Sleep(time.Second)
		sim.readAt(api, 0, 20)
	})
}

func TestMediaRouteProbeWaitsForTheFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.fallSilent(api)
		sim.answer = nil
		var probed []time.Time
		sim.probed = func(context.Context, *fakeConn, *tg.UploadGetFileRequest) error {
			probed = append(probed, time.Now())
			return nil
		}
		time.Sleep(10 * time.Second)
		sim.refuse = func(int) error { time.Sleep(100 * time.Millisecond); return nil } // the pool takes that long to open
		started, gate := time.Now(), sim.factory.floodGate(42)
		sim.before = func(context.Context) error {
			gate.Note(tg.UploadGetFileRequestTypeID, 2*time.Minute) // while the pool opens
			return nil
		}
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Minute)
		gate.Note(tg.UploadGetFileRequestTypeID, 2*time.Minute)
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		if len(probed) != 1 || probed[0].Sub(started) < 3*time.Minute || probed[0].Sub(started) > 3*time.Minute+time.Second {
			t.Fatalf("probes at %v, the wait ended 3m after %v", probed, started)
		}
		sim.expect(api, 2, 20, 0)
	})
}

// The pool opens at once, but its first connection takes two seconds.
func TestMediaRouteProbeWaitsForAFloodDuringTheDial(t *testing.T) {
	for _, end := range []string{"answer", "silence", "close"} {
		synctest.Test(t, func(t *testing.T) {
			sim := newMediaSim(t, true)
			api, closePool := sim.client(4)
			sim.warm(api, 2)
			sim.fallSilent(api)
			sim.answer = nil
			sim.dial = func(context.Context, int) error { time.Sleep(2 * time.Second); return nil }
			var probed atomic.Int32
			sim.probed = func(ctx context.Context, conn *fakeConn, _ *tg.UploadGetFileRequest) error {
				if probed.Add(1); end == "silence" {
					return silentConn(ctx, conn, nil)
				}
				return nil
			}
			time.Sleep(10 * time.Second)
			sim.expect(api, 2, 2, 0)
			time.Sleep(100 * time.Millisecond)
			sim.factory.floodGate(42).Note(tg.UploadGetFileRequestTypeID, 30*time.Second)
			time.Sleep(29 * time.Second)
			synctest.Wait()
			if probed.Load() != 0 {
				t.Error("the probe did not wait for the end of the flood wait")
			}
			if end == "close" {
				started := time.Now()
				if closePool(); time.Since(started) != 0 || probed.Load() != 0 {
					t.Errorf("Close() took %s, %d probes", time.Since(started), probed.Load())
				}
				return
			}
			defer closePool()
			time.Sleep(2 * time.Second)
			if probed.Load() != 1 {
				t.Errorf("%d probes after the flood wait", probed.Load())
			}
			if end == "silence" {
				time.Sleep(mediaPoolLimit)
				if synctest.Wait(); sim.closed.Load() != 2 {
					t.Error("the pool of a try without an answer stays open")
				}
				return
			}
			sim.expect(api, 2, 20, 0)
		})
	}
}

// A time without reads is no good time.
func TestMediaRouteTriesLessOftenUntilItHasWorked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := captureLog(t)
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		sim.warm(api, 2)
		sim.fallSilent(api)
		for range 2 {
			sim.answer = nil
			time.Sleep(time.Hour)
			sim.expect(api, 2, 2, 0)
			time.Sleep(time.Second)
			sim.expect(api, 2, 20, 0)
			time.Sleep(time.Hour)
			sim.fallSilent(api)
		}
		if got := log.String(); strings.Count(got, "retry_in=8.3s ") != 1 || strings.Count(got, "retry_in=16.6s ") != 1 || strings.Count(got, "retry_in=33.2s ") != 1 {
			t.Errorf("log = %s", got)
		}
	})
}

func TestMediaRouteAccountsDoNotReturnTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var accounts []*tg.Client
		for n := range 48 {
			sim.account = 7_000_000_001 + int64(n)*13
			api, closePool := sim.client(4)
			defer closePool()
			sim.warm(api, 2)
			accounts = append(accounts, api)
		}
		sim.answer = silence
		var falling sync.WaitGroup
		for _, api := range accounts {
			falling.Go(func() { sim.fallSilentTogether(api) })
		}
		falling.Wait()
		synctest.Wait()
		started, asked, most := time.Now(), sim.asked.Load(), int32(0)
		for before := asked; time.Since(started) <= 10*time.Second; time.Sleep(50 * time.Millisecond) {
			for _, api := range accounts {
				sim.expect(api, 2, 2, 0)
			}
			synctest.Wait()
			now := sim.asked.Load()
			if now != before && time.Since(started) < 7*time.Second {
				t.Fatalf("a try after %s", time.Since(started))
			}
			before, most = now, max(most, now-before)
		}
		if tried := sim.asked.Load() - asked; tried != 48 || most > 4 {
			t.Errorf("%d tries, up to %d at a time", tried, most)
		}
	})
}

// The early try of one account must not take the media-only addresses from the others.
func TestMediaRouteFailedReturnIsOnlyForItsAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(4)
		defer closePool()
		other, closeOther := sim.client(4)
		defer closeOther()
		sim.warm(api, 2)
		sim.warm(other, 2)
		sim.fallSilent(api)
		sim.answer, sim.dial = nil, refusedDial
		time.Sleep(10 * time.Second)
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Minute)
		if ok, failed := sim.factory.mediaFailures.claim(2); !ok || failed {
			t.Error("the addresses are given up for every account")
		}
		sim.expect(other, 2, 20, 0)
	})
}
