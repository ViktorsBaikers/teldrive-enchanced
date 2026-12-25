// Package images owns the process-wide image processor and its private disk cache.
package images

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	gimg "github.com/divyam234/gimg"
	"github.com/divyam234/gimg/diskcache"
	"github.com/divyam234/gimg/process"
	"github.com/gen2brain/vpx/vp8"
)

const (
	MaxDimension  = 2048
	MaxInputBytes = 32 << 20

	maxSourcePixels = 24_000_000
)

var ErrBusy = errors.New("image processor is busy")

type Service struct {
	processor *process.Processor
	cache     *diskcache.Cache
	requests  chan struct{}
	broken    sync.Map // from the key and version of a picture to the error of its panic
}

func New(directory string, maxBytes int64, maxAge time.Duration) (*Service, error) {
	var cache *diskcache.Cache
	var err error
	if directory != "" {
		cache, err = diskcache.Open(diskcache.Config{
			Directory: directory, MaxBytes: maxBytes, MaxAge: maxAge, CleanupInterval: time.Minute,
		})
		if err != nil {
			return nil, fmt.Errorf("open image cache: %w", err)
		}
	}
	p, err := process.New(process.Config{
		Concurrency: 2, Workers: 2, MaxInputBytes: MaxInputBytes,
		MaxSourcePixels: maxSourcePixels, MaxOutputPixels: MaxDimension * MaxDimension, Cache: cache,
	})
	if err != nil {
		if cache != nil {
			_ = cache.Close()
		}
		return nil, err
	}
	return &Service{processor: p, cache: cache, requests: make(chan struct{}, 32)}, nil
}

// stopGrace is the time that a transform has after the end of its context to report its own error,
// which names the cause.
const stopGrace = time.Second

// Transform writes nothing to dst after it has returned. A running decoder cannot be stopped: the
// caller leaves it soon after the end of ctx, and the decoder keeps its slot until it is done.
func (s *Service) Transform(ctx context.Context, dst io.Writer, source process.Source, width, height, quality int) error {
	select {
	case s.requests <- struct{}{}:
	default:
		return ErrBusy
	}
	opts := process.Options{
		Width: width, Height: height, Mode: process.Fit, Filter: gimg.Lanczos3,
		Encode: process.EncodeOptions{Format: process.WebP, Quality: quality, WebPMethod: 4},
	}
	var output bytes.Buffer
	done := make(chan error, 1)
	go func() {
		err := s.transform(ctx, &output, source, opts)
		<-s.requests
		done <- err
	}()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		select {
		case err = <-done:
		case <-time.After(stopGrace):
			return ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	_, err = output.WriteTo(dst)
	return err
}

func (s *Service) transform(ctx context.Context, dst io.Writer, source process.Source, opts process.Options) (err error) {
	// The processor never ends the entry of a cached picture whose decoder panicked: whoever asks
	// for that picture again would wait for it in vain.
	picture := [2]string{source.Key, source.Version}
	if err, ok := s.broken.Load(picture); ok {
		return err.(error)
	}
	// net/http catches a panic only in the goroutine of the request.
	defer func() {
		if cause := recover(); cause != nil {
			slog.ErrorContext(ctx, "images.decoder_panic", "panic", fmt.Sprintf("%v\n\n%s", cause, debug.Stack()))
			err = fmt.Errorf("image decoder panicked: %v", cause)
			s.broken.Store(picture, err)
		}
	}()
	open := source.Open
	source.Open = func(ctx context.Context) (io.ReadCloser, error) {
		reader, err := open(ctx)
		if err != nil || reader == nil {
			return reader, err
		}
		return &frameLimiter{ReadCloser: reader}, nil
	}
	if s.cache != nil {
		_, err := s.processor.TransformCached(ctx, dst, source, opts)
		return err
	}
	reader, err := source.Open(ctx)
	if err != nil {
		return err
	}
	_, err = s.processor.Transform(ctx, dst, reader, opts)
	return errors.Join(err, reader.Close())
}

// frameLimiter refuses a WebP file with a frame above the limit of pixels. The processor compares
// the canvas only, but the decoder takes the memory for the size that the frame names.
type frameLimiter struct {
	io.ReadCloser
	checked io.Reader
}

func (r *frameLimiter) Read(p []byte) (int, error) {
	if r.checked == nil {
		buffered := bufio.NewReader(r.ReadCloser)
		r.checked = buffered
		if head, _ := buffered.Peek(12); len(head) == 12 && string(head[:4]) == "RIFF" && string(head[8:]) == "WEBP" {
			data, err := io.ReadAll(io.LimitReader(buffered, MaxInputBytes+1))
			if err != nil {
				return 0, err
			}
			if largeWebPFrame(data) {
				return 0, errors.New("WebP frame exceeds the pixel limit")
			}
			r.checked = bytes.NewReader(data)
		}
	}
	return r.checked.Read(p)
}

// largeWebPFrame looks at every place that could begin a frame, not only at those where the
// container has one: so it cannot read a broken container in another way than the decoder.
func largeWebPFrame(data []byte) bool {
	for {
		i := bytes.Index(data, []byte("VP8"))
		if i < 0 || len(data) < i+13 {
			return false
		}
		data = data[i+3:]
		kind, size, frame := data[0], binary.LittleEndian.Uint32(data[1:]), data[5:]
		if uint64(size) > uint64(len(frame)) {
			continue
		}
		var width, height uint32
		switch kind {
		case ' ':
			if header, err := vp8.ParseFrameHeader(frame); err == nil {
				width, height = uint32(header.Width), uint32(header.Height)
			}
		case 'L':
			if bits := binary.LittleEndian.Uint32(frame[1:]); frame[0] == 0x2f && bits>>29 == 0 {
				width, height = bits&0x3fff+1, bits>>14&0x3fff+1
			}
		}
		if width*height > maxSourcePixels {
			return true
		}
	}
}

func (s *Service) Close() error {
	err := s.processor.Close()
	if s.cache != nil {
		err = errors.Join(err, s.cache.Close())
	}
	return err
}
