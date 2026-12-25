package telegramstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func savePart(ctx context.Context, api *tg.Client, part int) error {
	saved, err := api.UploadSaveBigFilePart(ctx, &tg.UploadSaveBigFilePartRequest{FileID: 1, FilePart: part, FileTotalParts: 24, Bytes: []byte{byte(part)}})
	if err == nil && !saved {
		return errors.New("the part was not saved")
	}
	return err
}

// expectSaves checks how many different parts arrived over each route.
func (s *mediaSim) expectSaves(media, regular int) {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.saves["media_only"]) != media || len(s.saves["regular"]) != regular {
		s.t.Errorf("parts over the media-only addresses = %d, over the regular ones = %d, want %d and %d", len(s.saves["media_only"]), len(s.saves["regular"]), media, regular)
	}
}

// upload stores a document of 24 parts through 8 connections and checks its bytes.
func (s *mediaSim) upload(api *tg.Client) {
	s.t.Helper()
	s.uploadSize(api, 24*telegramUploadPart-7)
}

func (s *mediaSim) uploadSize(api *tg.Client, size int) {
	s.t.Helper()
	content := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{1}).Read(content)
	published := s.published.Load()
	got, err := NewGotdStorage(channelSelectionRunner{api: api}, nil).Upload(context.Background(), UploadRequest{
		UserID: 1, ChannelID: 202, Name: "part", Size: int64(len(content)), Reader: bytes.NewReader(content), Threads: 8,
	})
	if err != nil || got != (StoredPart{ChannelID: 202, MessageID: 8, Size: int64(len(content))}) {
		s.t.Errorf("Upload() = %+v, %v", got, err)
	}
	if !bytes.Equal(s.content(), content) || s.published.Load() != published+1 {
		s.t.Errorf("the stored bytes are right: %t, messages = %d", bytes.Equal(s.content(), content), s.published.Load()-published)
	}
}

func TestMediaRouteSavesParts(t *testing.T) {
	for _, on := range []bool{true, false} {
		t.Run(fmt.Sprintf("media-only %t", on), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, on)
				api, closePool := sim.client(8)
				defer closePool()
				before := metricSamples(t, "teldrive_telegram_")
				sim.upload(api)
				media, regular, pools, connections := 24, 0, int32(1), int32(8)
				if !on {
					media, regular, pools, connections = 0, 24, 0, 0
				}
				sim.expectSaves(media, regular)
				after := metricSamples(t, "teldrive_telegram_")
				for name, want := range map[string]int{
					`teldrive_telegram_upload_requests_total{route="media_only"}`:                        media,
					`teldrive_telegram_upload_requests_total{route="regular"}`:                           regular,
					`teldrive_telegram_download_requests_total{route="media_only"}`:                      0,
					`teldrive_telegram_rpc_attempts_total{method="upload.saveBigFilePart",outcome="ok"}`: 24,
				} {
					if got := after[name] - before[name]; got != float64(want) {
						t.Errorf("%s = %v, want %d", name, got, want)
					}
				}
				if sim.asked.Load() != pools || sim.media.conns.Load() != connections {
					t.Errorf("media-only pools = %d, connections = %d, want %d and %d", sim.asked.Load(), sim.media.conns.Load(), pools, connections)
				}
			})
		})
	}
}

// A client that has read does not upload again, so its connections for uploads must not stay.
func TestMediaRouteReadAfterUpload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(8)
		defer closePool()
		sim.upload(api)
		for range 2 {
			if got, err := readFrom(t.Context(), api, 2); err != nil || got != 20 {
				t.Errorf("read = %d, %v, want 20 from the media-only addresses", got, err)
			}
		}
		synctest.Wait()
		if sim.opened.Load() != 2 || sim.closed.Load() != 1 {
			t.Errorf("%d media-only pools opened, %d closed, want 2 and 1", sim.opened.Load(), sim.closed.Load())
		}
	})
}

func TestMediaRouteForUploadsOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, false)
		sim.factory.config.UploadMediaOnly = true
		sim.refuse = func(dc int) error { return fmt.Errorf("%w: DC %d", telegram.ErrNoMediaOnly, dc) }
		for _, want := range [][2]int{{0, 24}, {24, 0}} { // without the addresses the home pool takes over
			api, closePool := sim.client(8)
			defer closePool()
			sim.upload(api)
			sim.expectSaves(want[0], want[1])
			sim.parts = nil
			asked := sim.asked.Load()
			if _, err := api.UploadGetFile(t.Context(), &tg.UploadGetFileRequest{Location: &tg.InputDocumentFileLocation{}, Limit: telegramReadChunk}); err != nil {
				t.Error(err)
			}
			if sim.asked.Load() != asked {
				t.Error("a read opened the media-only addresses")
			}
			sim.refuse = nil
		}
	})
}

// A small file uses the regular connection that is open already for one part at a
// time: a file with one part would only wait for another connection.
func TestMediaRouteSavesSmallFiles(t *testing.T) {
	for _, test := range []struct{ size, media, regular, pools int }{
		{40_000, 0, 1, 0},
		{300_000, 0, 1, 0},
		{telegramUploadPart, 0, 1, 0},
		{telegramUploadPart + 1, 1, 1, 1},
		{5_000_000, 9, 1, 1},
		{10 << 20, 19, 1, 1},
	} {
		t.Run(fmt.Sprint(test.size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(8)
				defer closePool()
				before := metricSamples(t, "teldrive_telegram_upload_")
				sim.uploadSize(api, test.size)
				sim.expectSaves(test.media, test.regular)
				if sim.asked.Load() != int32(test.pools) {
					t.Errorf("media-only pools = %d, want %d", sim.asked.Load(), test.pools)
				}
				after := metricSamples(t, "teldrive_telegram_upload_")
				for route, want := range map[string]int{"media_only": test.media, "regular": test.regular} {
					name := `teldrive_telegram_upload_requests_total{route="` + route + `"}`
					if got := after[name] - before[name]; got != float64(want) {
						t.Errorf("%s = %v, want %d", name, got, want)
					}
				}
			})
		})
	}
}

// Whatever happens to the media-only addresses, the upload goes on over the
// regular ones with the right bytes, and the next clients know about it.
func TestMediaRouteSavesWithoutMediaAddresses(t *testing.T) {
	lost := func(context.Context, *fakeConn, bin.Decoder) error {
		time.Sleep(10 * time.Millisecond)
		return fmt.Errorf("%w: %w", rpc.ErrResultLost, context.Canceled)
	}
	for _, test := range []struct {
		name  string
		setup func(*mediaSim)
		limit time.Duration
		log   string
	}{
		{"no addresses", func(s *mediaSim) {
			s.refuse = func(dc int) error { return fmt.Errorf("%w: DC %d", telegram.ErrNoMediaOnly, dc) }
		}, 0, "media_only_unavailable"},
		{"refused", func(s *mediaSim) { s.dial = refusedDial }, 0, "media_only_failed"},
		{"no answer to the dial", func(s *mediaSim) { s.dial = hangingDial }, mediaOpenLimit, "media_only_failed"},
		{"connection never ready", func(s *mediaSim) { s.media.open = 0 }, mediaOpenLimit, "media_only_failed"},
		{"silent", func(s *mediaSim) { s.answer = silentConn }, mediaSaveLimit, "media_only_failed"},
		{"silent until the request is cancelled", func(s *mediaSim) {
			s.answer = func(ctx context.Context, _ *fakeConn, _ bin.Decoder) error { <-ctx.Done(); return ctx.Err() }
		}, mediaSaveLimit, "media_only_failed"},
		{"every connection ends", func(s *mediaSim) { s.answer = lost }, time.Second, "media_only_failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := captureLog(t)
				sim := newMediaSim(t, true)
				test.setup(sim)
				api, closePool := sim.client(8)
				defer closePool()
				started := time.Now()
				sim.upload(api)
				if took := time.Since(started); took < test.limit-time.Second || took > test.limit+time.Second {
					t.Errorf("Upload() took %s, want about %s", took, test.limit)
				}
				sim.expectSaves(0, 24)
				next, closeNext := sim.client(8)
				defer closeNext()
				asked, started := sim.asked.Load(), time.Now()
				sim.upload(next)
				if took := time.Since(started); took != 0 {
					t.Errorf("the next Upload() took %s", took)
				}
				if test.log == "media_only_failed" && sim.asked.Load() != asked {
					t.Error("the next client tried the media-only addresses")
				}
				if got := strings.Count(log.String(), test.log); got != 1 || !strings.Contains(log.String(), "method=upload.saveBigFilePart") {
					t.Errorf("log = %s", log)
				}
				if ok, again := sim.factory.mediaFailures.claim(2); !ok || again {
					t.Error("the reads lost the media-only addresses too")
				}
				sim.refuse, sim.dial, sim.answer, sim.media.open = nil, nil, nil, fakeOpenTime
				time.Sleep(mediaRetry + time.Second)
				again, closeAgain := sim.client(8)
				defer closeAgain()
				if err := savePart(t.Context(), again, 0); err != nil {
					t.Error(err)
				}
				time.Sleep(time.Second)
				if err := savePart(t.Context(), again, 1); err != nil || sim.saves["media_only"][1] != 1 {
					t.Errorf("save after %s = %v, arrived over the media-only addresses: %t", mediaRetry, err, sim.saves["media_only"][1] == 1)
				}
			})
		})
	}
}

// On a slow link a part may wait longer than the limit, while others get answers.
func TestMediaRouteSavesOnSlowLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := captureLog(t)
		sim := newMediaSim(t, true)
		var mu sync.Mutex
		slot := time.Now()
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error {
			mu.Lock()
			slot = slot.Add(mediaSaveLimit / 6) // one part after the other, so that each takes longer than the limit
			wait := time.Until(slot)
			mu.Unlock()
			time.Sleep(wait)
			return nil
		}
		api, closePool := sim.client(8)
		defer closePool()
		sim.upload(api)
		sim.expectSaves(24, 0)
		if log.Len() != 0 {
			t.Errorf("log = %s", log)
		}
	})
}

// Eight parts of 512 KiB share an uplink of 640 kbit/s: no answer for 52 s, but the
// link takes bytes until the rest is in its buffers.
func TestMediaRouteSavesOnVerySlowLink(t *testing.T) {
	const wholePart, taking = 52 * time.Second, 20 * time.Second
	for _, dies := range []bool{false, true} {
		t.Run(fmt.Sprintf("dies %t", dies), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				log := captureLog(t)
				sim := newMediaSim(t, true)
				sim.answer = func(ctx context.Context, _ *fakeConn, _ bin.Decoder) error {
					started, until := time.Now(), taking
					if dies {
						until = 5 * time.Second
					}
					for time.Since(started) < until {
						(*sim.sent.Load())()
						time.Sleep(time.Second)
					}
					if dies {
						<-ctx.Done()
						return ctx.Err()
					}
					time.Sleep(wholePart - time.Since(started))
					return nil
				}
				api, closePool := sim.client(8)
				defer closePool()
				started := time.Now()
				sim.upload(api)
				took := time.Since(started).Round(time.Second)
				if !dies {
					sim.expectSaves(24, 0)
					if log.Len() != 0 || took != 3*wholePart {
						t.Errorf("Upload() took %s, log = %s", took, log)
					}
					return
				}
				sim.expectSaves(0, 24)
				if took < 34*time.Second || took > 36*time.Second {
					t.Errorf("Upload() took %s, want 30 s after the last bytes", took)
				}
			})
		})
	}
}

func TestMediaRouteSaveAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(8)
		defer closePool()
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error { return tgerr.New(420, "FLOOD_WAIT_30") }
		if err := savePart(t.Context(), api, 0); !tgerr.Is(err, "FLOOD_WAIT") {
			t.Errorf("save = %v", err)
		}
		if !sim.factory.UploadFlooded(42) || sim.factory.DownloadFlooded(42) {
			t.Errorf("the account waits before uploads: %t, before reads: %t", sim.factory.UploadFlooded(42), sim.factory.DownloadFlooded(42))
		}
		sim.answer = nil
		sent := sim.media.sent.Load()
		if err := savePart(t.Context(), api, 0); !tgerr.Is(err, "FLOOD_WAIT") || sim.media.sent.Load() != sent {
			t.Errorf("save during the flood wait = %v, requests = %d", err, sim.media.sent.Load()-sent)
		}
		time.Sleep(31 * time.Second)
		if err := savePart(t.Context(), api, 0); err != nil {
			t.Error(err)
		}
		sim.expectSaves(1, 0)
	})
}

// While the account has to wait, a part whose connection ended does not go to the
// regular addresses either.
func TestMediaRouteSaveLostDuringFlood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		var err error
		if sim.factory, err = NewFactory(FactoryConfig{AppID: 1, AppHash: "test", UploadMediaOnly: true, FloodWaitMaxWait: time.Second, MaxRetries: 1}); err != nil {
			t.Fatal(err)
		}
		api, closePool := sim.client(2)
		defer closePool()
		started := time.Now()
		answers := []error{tgerr.New(420, "FLOOD_WAIT_1"), fmt.Errorf("%w: %w", rpc.ErrResultLost, context.Canceled)}
		var asked atomic.Int32
		sim.answer = func(context.Context, *fakeConn, bin.Decoder) error {
			call := int(asked.Add(1))
			if call <= len(answers) {
				time.Sleep(time.Duration(call) * 10 * time.Millisecond)
				return answers[call-1]
			}
			if waited := time.Since(started); waited < time.Second {
				t.Errorf("request %d after %s", call, waited)
			}
			return nil
		}
		var saves sync.WaitGroup
		for part := range 2 {
			saves.Go(func() {
				if err := savePart(t.Context(), api, part); err != nil {
					t.Error(err)
				}
			})
		}
		saves.Wait()
		sim.expectSaves(2, 0)
	})
}

// The answer of a part that arrived is lost with its connection: it is sent again,
// mediaResends times over the media-only addresses and then over the regular ones.
func TestMediaRouteSaveTwiceIsHarmless(t *testing.T) {
	for _, test := range []struct {
		name            string
		loses           func(part, copies int) bool
		copies, seventh int // over the media-only addresses
		regular         int
	}{
		{"every first answer", func(_, copies int) bool { return copies == 1 }, 2, 2, 0},
		{"as often as an attempt is repeated", func(_, copies int) bool { return copies <= mediaResends }, mediaResends + 1, mediaResends + 1, 0},
		{"one part once more", func(part, copies int) bool { return part == 7 && copies <= mediaResends+1 }, 1, mediaResends + 1, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sim := newMediaSim(t, true)
				api, closePool := sim.client(8)
				defer closePool()
				sim.answer = func(context.Context, *fakeConn, bin.Decoder) error { time.Sleep(10 * time.Millisecond); return nil }
				sim.loses = test.loses
				sim.upload(api)
				sim.expectSaves(24, test.regular)
				for part, copies := range sim.saves["media_only"] {
					want := test.copies
					if part == 7 {
						want = test.seventh
					}
					if copies != want {
						t.Errorf("part %d arrived %d times, want %d", part, copies, want)
					}
				}
				if sim.closed.Load() != 0 {
					t.Error("the route ended")
				}
			})
		})
	}
}

func TestMediaRouteSaveCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		api, closePool := sim.client(1)
		defer closePool()
		sim.answer = func(ctx context.Context, _ *fakeConn, _ bin.Decoder) error { <-ctx.Done(); return ctx.Err() }
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		started := time.Now()
		if err := savePart(ctx, api, 0); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != 5*time.Second {
			t.Errorf("cancelled save = %v after %s", err, time.Since(started))
		}
		sim.answer = nil
		if err := savePart(t.Context(), api, 1); err != nil {
			t.Error(err)
		}
		sim.expectSaves(1, 0)
	})
}

func TestMediaRouteSaveWhileClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sim := newMediaSim(t, true)
		sim.answer = silentConn
		api, closePool := sim.client(1)
		done := make(chan error, 1)
		go func() { done <- savePart(context.Background(), api, 0) }()
		time.Sleep(time.Second)
		closePool()
		if err := <-done; !errors.Is(err, errMigratingPoolClosed) {
			t.Errorf("save during the close = %v", err)
		}
		if sim.closed.Load() != 1 {
			t.Errorf("closed pools = %d", sim.closed.Load())
		}
		sim.expectSaves(0, 0)
	})
}
