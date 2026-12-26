package api

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

// pacedStorage gives the first byte after wait and then a megabyte each second.
type pacedStorage struct {
	streamTestStorage
	wait time.Duration
}

type pacedReader struct {
	io.Reader
	wait time.Duration
}

func (s *pacedStorage) OpenRange(ctx context.Context, request telegramstore.RangeRequest) (io.ReadCloser, error) {
	reader, err := s.streamTestStorage.OpenRange(ctx, request)
	return io.NopCloser(&pacedReader{reader, s.wait}), err
}

func (r *pacedReader) Read(p []byte) (int, error) {
	time.Sleep(r.wait)
	r.wait = 0
	n, err := r.Reader.Read(p)
	time.Sleep(time.Duration(n) * time.Second / (1 << 20))
	return n, err
}

// stalledWriter is a client that takes nothing between two times.
type stalledWriter struct {
	*httptest.ResponseRecorder
	started, from, until time.Time
}

func (w *stalledWriter) Write(p []byte) (int, error) {
	if now := time.Now(); now.After(w.from) && now.Before(w.until) {
		time.Sleep(w.until.Sub(now))
	}
	return w.ResponseRecorder.Write(p)
}

func TestContentStreamsShowOpenReadsOfTheOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 20 << 20
		file, parts := streamTestFile(size)
		storage := &pacedStorage{streamTestStorage{data: make([]byte, size)}, 4 * time.Second}
		handler := &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, storage, nil)}
		started := time.Now()
		client := &stalledWriter{ResponseRecorder: httptest.NewRecorder(), from: started.Add(14 * time.Second), until: started.Add(24 * time.Second)}
		ctx, notes := WithRequestNotes(t.Context())
		notes.UserAgent = "rclone/v1.0.3"
		done := make(chan error, 1)
		go func() {
			done <- NewRawHandler(handler).streamFile(ctx, client, file.UserID, file.ID.Bytes, file, gen.NewOptString("bytes=1048576-"), gen.OptETag{}, gen.OptString{}, false)
		}()
		at := func(second int) (streamState, *contentStream) {
			t.Helper()
			time.Sleep(time.Until(started.Add(time.Duration(second)*time.Second + time.Millisecond)))
			synctest.Wait()
			streams := handler.streams.of(file.UserID)
			if len(streams) != 1 || len(handler.streams.of(file.UserID+1)) != 0 {
				t.Fatalf("second %d: %d streams of the owner, %d of another user", second, len(streams), len(handler.streams.of(file.UserID+1)))
			}
			return streams[0].state(time.Now()), streams[0]
		}

		if state, stream := at(1); !state.waitingSince.IsZero() || state.position != 1<<20 || stream.program != "rclone/v1.0.3" || stream.name != file.Name {
			t.Errorf("after a second: %+v of %q by %q", state, stream.name, stream.program)
		}
		if state, _ := at(3); !state.waitingSince.Equal(started) || state.rate != 0 {
			t.Errorf("before the first byte: %+v, want a wait since the start", state)
		}
		if state, _ := at(13); !state.waitingSince.IsZero() || state.rate < 9<<20/10 || state.rate > 11<<20/10 || state.position < 9<<20 || state.position > 11<<20 {
			t.Errorf("while it reads: %+v, want about 1 MiB a second", state)
		}
		if state, _ := at(22); !state.waitingSince.IsZero() || state.rate != 0 {
			t.Errorf("while the client takes nothing: %+v, want no wait for Telegram", state)
		}
		if err := <-done; err != nil || client.Body.Len() != size-1<<20 {
			t.Fatalf("streamFile() = %v with %d bytes", err, client.Body.Len())
		}
		if left := handler.streams.of(file.UserID); len(left) != 0 {
			t.Errorf("%d streams are left after the end", len(left))
		}
	})
}

func TestContentStreamsForgetAFailedRead(t *testing.T) {
	file, parts := streamTestFile(1 << 20)
	handler := &Handler{Downloader: transfer.NewDownloader(streamTestCatalog{file, parts}, &streamTestStorage{err: telegramstore.ErrMessageNotFound}, nil)}
	if err := NewRawHandler(handler).streamFile(t.Context(), httptest.NewRecorder(), file.UserID, file.ID.Bytes, file, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false); err == nil {
		t.Fatal("the read did not fail")
	}
	if len(handler.streams.open) != 0 {
		t.Errorf("%d streams are left", len(handler.streams.open))
	}
}

func TestContentStreamsAreRaceFree(t *testing.T) {
	var streams contentStreams
	file, _ := streamTestFile(1 << 20)
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			for range 50 {
				stream := streams.start(t.Context(), file.UserID, uuid.UUID(file.ID.Bytes), file, 0)
				_, _ = io.Copy(io.Discard, watchedReader{bytes.NewReader(make([]byte, 1<<20)), stream})
				stream.end()
			}
		})
	}
	for range 200 {
		for _, stream := range streams.of(file.UserID) {
			if state := stream.state(time.Now()); state.position < 0 || state.position > 1<<20 {
				t.Errorf("position %d", state.position)
			}
		}
	}
	readers.Wait()
	if len(streams.open) != 0 {
		t.Errorf("%d streams are left", len(streams.open))
	}
}

func TestShortProgram(t *testing.T) {
	for agent, want := range map[string]string{
		"":              "",
		"rclone/v1.0.3": "rclone/v1.0.3",
		"rclone/":       "rclone",
		"VLC/3.0.21 LibVLC/3.0.21 (private detail)":                                                                       "VLC/3.0.21",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36":           "Chrome 140",
		"Mozilla/5.0 (Windows NT 10.0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36 Edg/140.0.1": "Edge 140",
		"Mozilla/5.0 (X11; Linux x86_64; rv:145.0) Gecko/20100101 Firefox/145.0":                                          "Firefox 145",
		"Mozilla/5.0 (iPhone) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.6 Mobile/15E148 Safari/604.1":           "Safari 18",
		"Mozilla/5.0 (compatible; bot)":  "Mozilla/5.0",
		strings.Repeat("ж", 80) + "\xff": strings.Repeat("ж", 60),
	} {
		if got := shortProgram(agent); got != want {
			t.Errorf("shortProgram(%q) = %q, want %q", agent, got, want)
		}
	}
}

func BenchmarkWatchedReader(b *testing.B) {
	var streams contentStreams
	file, _ := streamTestFile(1 << 20)
	reader := watchedReader{emptyReader{}, streams.start(b.Context(), 1, uuid.New(), file, 0)}
	buffer := make([]byte, 32<<10)
	for b.Loop() {
		_, _ = reader.Read(buffer)
	}
}

type emptyReader struct{}

func (emptyReader) Read(p []byte) (int, error) { return len(p), nil }
