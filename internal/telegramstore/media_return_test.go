package telegramstore

import (
	"context"
	"slices"
	"strings"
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
	for range mediaSilentRequests {
		if got, err := readFrom(s.t.Context(), api, 2); err != nil || got != 2 {
			s.t.Errorf("read = %d, %v", got, err)
		}
	}
	synctest.Wait()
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
		if tries := sim.tries(api, 10*time.Second); len(tries) != 0 {
			t.Errorf("tried again after %v s", tries)
		}
		sim.answer = nil
		sim.expect(api, 2, 2, 0) // does not wait for the probe
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)

		// It falls silent again at once: the next try comes later.
		sim.fallSilent(api)
		if tries := sim.tries(api, 20*time.Second); len(tries) != 0 {
			t.Errorf("tried again after %v s", tries)
		}
		sim.answer = nil
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)

		// After a long good time it is a new silence.
		time.Sleep(2 * mediaRetry)
		sim.expect(api, 2, 20, 0)
		sim.fallSilent(api)
		time.Sleep(10 * time.Second)
		sim.answer = nil
		sim.expect(api, 2, 2, 0)
		time.Sleep(time.Second)
		sim.expect(api, 2, 20, 0)
		if got := log.String(); strings.Count(got, "media_only_failed") != 3 || strings.Count(got, "media_only_restored") != 3 || strings.Count(got, "retry_in=10s") != 2 || strings.Count(got, "retry_in=20s") != 1 {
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
		if got, want := sim.tries(api, 25*time.Minute), []int{10, 90, 190, 330, 550, 910, 1270}; !slices.Equal(got, want) {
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
				var probes []int
				before := metricSamples(t, "teldrive_telegram_download_requests_total")
				sim.probed = func(limit int) error { probes = append(probes, limit); return answer }
				time.Sleep(10 * time.Second)
				sim.expect(api, 2, 2, 0)
				time.Sleep(time.Second)
				synctest.Wait()
				sim.probed = nil
				time.Sleep(time.Second)
				sim.expect(api, 2, 20, 0)
				const counted = `teldrive_telegram_download_requests_total{route="media_only"}`
				if got := metricSamples(t, "teldrive_telegram_download_requests_total")[counted] - before[counted]; got != 2 {
					t.Errorf("media-only requests = %v, want the probe and the read", got)
				}
				if !slices.Equal(probes, []int{telegramReadAlign}) {
					t.Errorf("probes of %v bytes", probes)
				}
			})
		})
	}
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
