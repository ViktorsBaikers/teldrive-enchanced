package images

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/divyam234/gimg/process"
	"github.com/gen2brain/vpx/webp"
)

func TestTransformCacheVersionsSizesQualityAndRestart(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir, 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	var input bytes.Buffer
	img := image.NewNRGBA(image.Rect(0, 0, 80, 40))
	img.Set(10, 10, color.NRGBA{R: 255, A: 128})
	if err := png.Encode(&input, img); err != nil {
		t.Fatal(err)
	}
	var opens atomic.Int32
	source := process.Source{Key: "user/file", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		opens.Add(1)
		return io.NopCloser(bytes.NewReader(input.Bytes())), nil
	}}
	run := func(width, height, quality int) []byte {
		t.Helper()
		var output bytes.Buffer
		if err := s.Transform(context.Background(), &output, source, width, height, quality); err != nil {
			t.Fatal(err)
		}
		config, err := webp.DecodeConfig(bytes.NewReader(output.Bytes()))
		if err != nil || config.Width > width || config.Height > height {
			t.Fatalf("output config=%+v err=%v", config, err)
		}
		return output.Bytes()
	}
	first := run(40, 40, 85)
	if got := run(40, 40, 85); !bytes.Equal(first, got) || opens.Load() != 1 {
		t.Fatal("identical request missed cache")
	}
	decoded, err := webp.Decode(bytes.NewReader(first))
	if err != nil || decoded.Bounds().Dx() != 40 || decoded.Bounds().Dy() != 20 {
		t.Fatalf("aspect ratio: %v %v", decoded, err)
	}
	_, _, _, alpha := decoded.At(0, 0).RGBA()
	if alpha != 0 {
		t.Fatal("transparency lost")
	}
	run(20, 20, 85)
	run(40, 40, 60)
	source.Version = "2"
	run(40, 40, 85)
	if opens.Load() != 4 {
		t.Fatalf("opens=%d, want four distinct variants", opens.Load())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = New(dir, 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	run(40, 40, 85)
	if opens.Load() != 4 {
		t.Fatal("disk cache did not survive restart")
	}
}

func TestConcurrentMissesOpenSourceOnce(t *testing.T) {
	s, err := New(t.TempDir(), 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var input bytes.Buffer
	if err := jpeg.Encode(&input, image.NewRGBA(image.Rect(0, 0, 40, 20)), nil); err != nil {
		t.Fatal(err)
	}
	var opens atomic.Int32
	source := process.Source{Key: "file", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		opens.Add(1)
		return io.NopCloser(bytes.NewReader(input.Bytes())), nil
	}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := s.Transform(context.Background(), io.Discard, source, 80, 80, 85); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if opens.Load() != 1 {
		t.Fatalf("opens=%d", opens.Load())
	}
}

func TestUncachedInvalidAndCanceledImages(t *testing.T) {
	s, err := New("", 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	source := process.Source{Key: "file", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewBufferString("not an image")), nil
	}}
	if err := s.Transform(context.Background(), io.Discard, source, 20, 20, 85); err == nil {
		t.Fatal("invalid image accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Transform(ctx, io.Discard, source, 20, 20, 85); err == nil {
		t.Fatal("canceled request accepted")
	}
}

func TestJPEGOrientationAndNoUpscaling(t *testing.T) {
	s, err := New("", 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 80, 40)), nil); err != nil {
		t.Fatal(err)
	}
	// EXIF orientation 6: rotate the landscape image 90 degrees clockwise.
	exif := []byte{
		'E', 'x', 'i', 'f', 0, 0, 'I', 'I', 42, 0, 8, 0, 0, 0,
		1, 0, 0x12, 1, 3, 0, 1, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0,
	}
	input := append([]byte{0xff, 0xd8, 0xff, 0xe1, 0, byte(len(exif) + 2)}, exif...)
	input = append(input, encoded.Bytes()[2:]...)
	source := process.Source{Key: "oriented", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(input)), nil
	}}
	for _, tc := range []struct{ size, width, height int }{{20, 10, 20}, {160, 40, 80}} {
		var output bytes.Buffer
		if err := s.Transform(context.Background(), &output, source, tc.size, tc.size, 85); err != nil {
			t.Fatal(err)
		}
		cfg, err := webp.DecodeConfig(bytes.NewReader(output.Bytes()))
		if err != nil || cfg.Width != tc.width || cfg.Height != tc.height {
			t.Fatalf("size=%d config=%+v err=%v", tc.size, cfg, err)
		}
	}
}

// asDecoder makes a script run in place of the decoder.
func asDecoder(t *testing.T, s *Service, script string) {
	t.Helper()
	s.program = filepath.Join(t.TempDir(), "decoder")
	if err := os.WriteFile(s.program, []byte("#!/bin/sh\n"+script), 0o700); err != nil {
		t.Fatal(err)
	}
}

// waitForDecoders is for a request that ended before its decoder.
func waitForDecoders(s *Service) {
	for range cap(s.decoders) {
		s.decoders <- struct{}{}
	}
	for range cap(s.decoders) {
		<-s.decoders
	}
}

func picture(t *testing.T, key string) process.Source {
	t.Helper()
	var input bytes.Buffer
	if err := png.Encode(&input, image.NewGray(image.Rect(0, 0, 80, 40))); err != nil {
		t.Fatal(err)
	}
	return process.Source{Key: key, Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(input.Bytes())), nil
	}}
}

func logged(t *testing.T) *bytes.Buffer {
	var log bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(before) })
	return &log
}

func TestABrokenDecoderCostsItsPictureOnly(t *testing.T) {
	log := logged(t)
	for _, tc := range []struct{ name, script, want string }{
		{"hangs", "exec sleep 60", "deadline exceeded"},
		{"dies", "echo out of memory >&2; exit 2", "exit status 2"},
		{"is killed", "kill -9 $$", "signal: killed"},
		{"writes nonsense", "cat >/dev/null; echo nonsense", "image decoder failed"},
		{"writes nothing", "cat >/dev/null", "image decoder failed"},
		{"writes too much", "cat >/dev/null; head -c 20000000 /dev/zero", "image decoder failed"},
		{"refuses", "echo not a picture >&2; exit 3", "not a picture"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := New(t.TempDir(), 1<<20, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			own := s.program
			asDecoder(t, s, tc.script)
			log.Reset()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := s.Transform(ctx, io.Discard, picture(t, "file"), 40, 40, 85); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Transform() = %v, want %q", err, tc.want)
			}
			quiet := tc.name == "hangs" || tc.name == "refuses"
			if lines := strings.Count(log.String(), "images.decoder_failed"); quiet && lines != 0 || !quiet && lines != 1 {
				t.Errorf("%d lines in the log:\n%s", lines, log)
			}
			waitForDecoders(s)
			s.program = own
			if err := s.Transform(t.Context(), io.Discard, picture(t, "file"), 40, 40, 85); err != nil {
				t.Errorf("the next request: %v", err)
			}
		})
	}
}

func TestAPanicOfTheSourceIsAnError(t *testing.T) {
	log := logged(t)
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	err = s.Transform(t.Context(), io.Discard, process.Source{Open: func(context.Context) (io.ReadCloser, error) { panic("broken") }}, 40, 40, 85)
	if err == nil || !strings.Contains(err.Error(), "broken") || !strings.Contains(log.String(), "images.decoder_failed") {
		t.Fatalf("Transform() = %v, log:\n%s", err, log)
	}
}

func TestADecoderThatCannotStartIsLoggedOnce(t *testing.T) {
	log := logged(t)
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	own := s.program
	for round := range 2 {
		s.program = filepath.Join(t.TempDir(), "missing")
		for range 3 {
			if err := s.Transform(t.Context(), io.Discard, picture(t, "file"), 40, 40, 85); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("Transform() = %v", err)
			}
		}
		s.program = own
		if err := s.Transform(t.Context(), io.Discard, picture(t, "file"), 40, 40, 85); err != nil {
			t.Fatal(err)
		}
		if lines := strings.Count(log.String(), "images.decoder_not_started"); lines != round+1 {
			t.Errorf("%d lines after %d breaks:\n%s", lines, round+1, log)
		}
	}
}

func TestDecoderGetsNoSecretsAndNoFiles(t *testing.T) {
	t.Setenv("TELDRIVE_SECURITY_DATA_KEY", "secret")
	inherited, err := syscall.Open(os.DevNull, syscall.O_RDONLY, 0) // without O_CLOEXEC, as from the parent of the server
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(inherited)
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	asDecoder(t, s, "env >&2; echo files: $(ls /proc/self/fd) >&2; exit 3")
	err = s.Transform(t.Context(), io.Discard, picture(t, "file"), 40, 40, 85)
	// 3 is the folder that ls reads.
	if err == nil || strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "files: 0 1 2 3\n") {
		t.Fatalf("the decoder has: %v", err)
	}
}

func TestManyRequestsRunTwoDecoders(t *testing.T) {
	s, err := New(t.TempDir(), 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var opened, running, most, made, busy atomic.Int32
	var wg, two sync.WaitGroup
	two.Add(2)
	for i := range 200 {
		source := picture(t, strconv.Itoa(i))
		open := source.Open
		source.Open = func(ctx context.Context) (io.ReadCloser, error) {
			now := running.Add(1)
			defer running.Add(-1)
			for {
				if before := most.Load(); now <= before || most.CompareAndSwap(before, now) {
					break
				}
			}
			if opened.Add(1) <= 2 { // the first two are there at the same time
				two.Done()
				two.Wait()
			}
			return open(ctx)
		}
		wg.Go(func() {
			switch err := s.Transform(t.Context(), io.Discard, source, 40, 40, 85); {
			case err == nil:
				made.Add(1)
			case errors.Is(err, ErrBusy):
				busy.Add(1)
			default:
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if most.Load() != 2 || made.Load() < 32 || made.Load()+busy.Load() != 200 || len(s.requests)+len(s.decoders) != 0 {
		t.Fatalf("%d at once, %d made, %d busy, %d and %d places in use", most.Load(), made.Load(), busy.Load(), len(s.requests), len(s.decoders))
	}
}

func TestCloseEndsTheDecoders(t *testing.T) {
	s, err := New(t.TempDir(), 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	asDecoder(t, s, "exec sleep 60")
	results := make(chan error)
	opened := make(chan struct{}, 2)
	for i := range 5 {
		source := picture(t, strconv.Itoa(i))
		open := source.Open
		source.Open = func(ctx context.Context) (io.ReadCloser, error) { opened <- struct{}{}; return open(ctx) }
		go func() { results <- s.Transform(t.Context(), io.Discard, source, 40, 40, 85) }()
	}
	<-opened
	<-opened
	begin := time.Now()
	closed := make(chan error)
	go func() { closed <- s.Close() }()
	for range 5 {
		if err := <-results; !errors.Is(err, process.ErrClosed) {
			t.Errorf("Transform() = %v", err)
		}
	}
	if err := errors.Join(<-closed, s.Close()); err != nil || time.Since(begin) > 5*time.Second {
		t.Fatalf("Close() = %v after %v", err, time.Since(begin))
	}
	if err := s.Transform(t.Context(), io.Discard, picture(t, "late"), 40, 40, 85); !errors.Is(err, process.ErrClosed) {
		t.Fatalf("Transform() after Close() = %v", err)
	}
}

func TestCMYKJPEGKeepsItsColours(t *testing.T) {
	s, err := New("", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// One red 8x8 block in inverted CMYK, as Adobe programs write it: 255, 0, 0, 255.
	input := []byte("\xff\xd8\xff\xee\x00\x0eAdobe\x00\x64\x00\x00\x00\x00\x00" + "\xff\xdb\x00\x43\x00" + strings.Repeat("\x08", 64) +
		"\xff\xc0\x00\x14\x08\x00\x08\x00\x08\x04\x01\x11\x00\x02\x11\x00\x03\x11\x00\x04\x11\x00" +
		"\xff\xc4\x00\x15\x00\x01\x01" + strings.Repeat("\x00", 14) + "\x07\x08" +
		"\xff\xc4\x00\x14\x10\x01" + strings.Repeat("\x00", 15) + "\x00" +
		"\xff\xda\x00\x0e\x04\x01\x00\x02\x00\x03\x00\x04\x00\x00\x3f\x00" + "\x7f\x4f\xe9\xfc\xfe\xff\xd9")
	source := process.Source{Key: "cmyk", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(input)), nil
	}}
	var output bytes.Buffer
	if err := s.Transform(context.Background(), &output, source, 8, 8, 85); err != nil {
		t.Fatal(err)
	}
	img, err := webp.Decode(&output)
	if err != nil {
		t.Fatal(err)
	}
	if r, g, b, _ := img.At(4, 4).RGBA(); r>>8 < 200 || g>>8 > 60 || b>>8 > 60 {
		t.Fatalf("red became %d %d %d", r>>8, g>>8, b>>8)
	}
}

func TestRejectsOversizedDecodedImageBeforeAllocation(t *testing.T) {
	s, err := New("", 1<<20, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	input := encoded.Bytes()
	// The first one is a phone picture of 24 megapixels; here its content is missing.
	for size, refused := range map[[2]uint32]bool{{5712, 4284}: false, {5001, 5000}: true} {
		binary.BigEndian.PutUint32(input[16:20], size[0])
		binary.BigEndian.PutUint32(input[20:24], size[1])
		binary.BigEndian.PutUint32(input[29:33], crc32.ChecksumIEEE(input[12:29]))
		source := process.Source{Key: fmt.Sprint(size), Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(input)), nil
		}}
		if err := s.Transform(context.Background(), io.Discard, source, 20, 20, 85); err == nil || strings.Contains(err.Error(), "pixel limit") != refused {
			t.Errorf("%v: %v; refused for its size: %t", size, err, refused)
		}
	}
}
