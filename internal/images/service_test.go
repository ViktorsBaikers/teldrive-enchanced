package images

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

type stuckReader func()

func (r stuckReader) Read([]byte) (int, error) { r(); return 0, io.EOF }

func TestTransformLeavesAStuckDecoder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New("", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		source := func(read stuckReader) process.Source {
			return process.Source{Open: func(context.Context) (io.ReadCloser, error) { return io.NopCloser(read), nil }}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		begin := time.Now()
		err = s.Transform(ctx, io.Discard, source(func() { <-release }), 8, 8, 85)
		if left := time.Since(begin); !errors.Is(err, context.DeadlineExceeded) || left > 32*time.Second || len(s.requests) != 1 {
			t.Fatalf("Transform() = %v after %v with %d slots in use; want the deadline, at once, and the slot of the decoder", err, left, len(s.requests))
		}
		close(release)
		synctest.Wait()
		err = s.Transform(t.Context(), io.Discard, source(func() { panic("broken codec") }), 8, 8, 85)
		if err == nil || !strings.Contains(err.Error(), "broken codec") {
			t.Fatalf("Transform() = %v, want the panic as an error", err)
		}
		if err := s.Close(); err != nil || len(s.requests) != 0 {
			t.Fatalf("Close() = %v with %d slots in use", err, len(s.requests))
		}
	})
}

func TestAPictureThatBreaksTheDecoderIsRefusedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := New(t.TempDir(), 1<<20, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		opens := 0
		source := process.Source{Key: "file", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
			opens++
			return io.NopCloser(stuckReader(func() { panic("broken codec") })), nil
		}}
		begin := time.Now()
		for _, width := range []int{40, 40, 80} {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			err := s.Transform(ctx, io.Discard, source, width, 40, 85)
			cancel()
			if err == nil || !strings.Contains(err.Error(), "broken codec") {
				t.Errorf("width %d: %v after %v, want the panic", width, err, time.Since(begin))
			}
		}
		if waited := time.Since(begin); waited != 0 || opens != 1 {
			t.Errorf("waited %v and read the picture %d times", waited, opens)
		}
		var input bytes.Buffer
		if err := png.Encode(&input, image.NewGray(image.Rect(0, 0, 80, 40))); err != nil {
			t.Fatal(err)
		}
		source.Version = "2"
		source.Open = func(context.Context) (io.ReadCloser, error) { return io.NopCloser(&input), nil }
		if err := s.Transform(t.Context(), io.Discard, source, 40, 40, 85); err != nil {
			t.Errorf("the next version: %v", err)
		}
	})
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
	binary.BigEndian.PutUint32(input[16:20], 5000)
	binary.BigEndian.PutUint32(input[20:24], 5000)
	binary.BigEndian.PutUint32(input[29:33], crc32.ChecksumIEEE(input[12:29]))
	source := process.Source{Key: "large", Version: "1", Open: func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(input)), nil
	}}
	if err := s.Transform(context.Background(), io.Discard, source, 20, 20, 85); err == nil {
		t.Fatal("accepted image exceeding the source pixel limit")
	}
}
