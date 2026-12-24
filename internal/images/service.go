// Package images owns the process-wide image processor and its private disk cache.
package images

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"time"

	gimg "github.com/divyam234/gimg"
	"github.com/divyam234/gimg/diskcache"
	"github.com/divyam234/gimg/process"
)

const (
	MaxDimension  = 2048
	MaxInputBytes = 32 << 20
)

var ErrBusy = errors.New("image processor is busy")

type Service struct {
	processor *process.Processor
	cache     *diskcache.Cache
	requests  chan struct{}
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
		MaxSourcePixels: 24_000_000, MaxOutputPixels: MaxDimension * MaxDimension, Cache: cache,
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
	// net/http catches a panic only in the goroutine of the request.
	defer func() {
		if cause := recover(); cause != nil {
			slog.ErrorContext(ctx, "images.decoder_panic", "panic", fmt.Sprintf("%v\n\n%s", cause, debug.Stack()))
			err = fmt.Errorf("image decoder panicked: %v", cause)
		}
	}()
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

func (s *Service) Close() error {
	err := s.processor.Close()
	if s.cache != nil {
		err = errors.Join(err, s.cache.Close())
	}
	return err
}
