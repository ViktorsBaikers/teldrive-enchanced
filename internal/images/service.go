// Package images makes small pictures and owns their private disk cache.
package images

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/divyam234/gimg/diskcache"
	"github.com/divyam234/gimg/process"
	"golang.org/x/sync/singleflight"
)

const (
	MaxDimension  = 2048
	MaxInputBytes = 32 << 20
)

var (
	ErrBusy        = errors.New("image processor is busy")
	ErrUnavailable = errors.New("image decoder cannot be started")

	errLeft = errors.New("the request that made the picture has ended")
)

type Service struct {
	cache    *diskcache.Cache
	program  string
	patience time.Duration // for a decoder that has the whole picture
	requests chan struct{} // waiting for a picture that is not in the cache
	decoders chan struct{} // running
	flights  singleflight.Group
	stopped  context.Context
	close    func() error
	refused  atomic.Bool // the system did not start the last decoder
}

func New(directory string, maxBytes int64, maxAge time.Duration) (*Service, error) {
	stopped, stop := context.WithCancel(context.Background())
	s := &Service{program: ownProgram(), patience: 15 * time.Second, requests: make(chan struct{}, 32), decoders: make(chan struct{}, 2), stopped: stopped}
	if directory != "" {
		var err error
		s.cache, err = diskcache.Open(diskcache.Config{
			Directory: directory, MaxBytes: maxBytes, MaxAge: maxAge, CleanupInterval: time.Minute,
		})
		if err != nil {
			stop()
			return nil, fmt.Errorf("open image cache: %w", err)
		}
	}
	s.close = sync.OnceValue(func() error {
		stop()
		for range cap(s.decoders) {
			s.decoders <- struct{}{}
		}
		if s.cache == nil {
			return nil
		}
		return s.cache.Close()
	})
	return s, nil
}

// Close ends the running decoders and waits for their end.
func (s *Service) Close() error { return s.close() }

// Transform writes the picture as WebP, no larger than width and height. Requests for the same
// picture share the decoder of the first one. When that one ends early, another begins anew.
func (s *Service) Transform(ctx context.Context, dst io.Writer, source process.Source, width, height, quality int) error {
	if s.stopped.Err() != nil {
		return process.ErrClosed
	}
	key := fmt.Sprintf("%x", sha256.Sum256(fmt.Appendf(nil, "%q %q %d %d %d", source.Key, source.Version, width, height, quality)))
	picture, err := s.cached(ctx, key)
	if err != nil {
		return err
	}
	if picture == nil {
		select {
		case s.requests <- struct{}{}:
			defer func() { <-s.requests }()
		default:
			return ErrBusy
		}
		for picture == nil {
			made := s.flights.DoChan(key, func() (any, error) { return s.make(ctx, key, source, width, height, quality) })
			select {
			case result := <-made:
				if result.Err != nil && result.Err != errLeft {
					return result.Err
				}
				picture = result.Val.([]byte)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	_, err = dst.Write(picture)
	return err
}

func (s *Service) make(ctx context.Context, key string, source process.Source, width, height, quality int) (picture []byte, err error) {
	request := ctx
	defer func() {
		// net/http catches a panic of the source only in the goroutine of the request.
		if cause := recover(); cause != nil {
			err = fmt.Errorf("image source panicked: %v", cause)
			slog.ErrorContext(request, "images.decoder_failed", "error", err, "output", string(debug.Stack()))
		}
		if err != nil && request.Err() != nil {
			picture, err = nil, errLeft
		}
	}()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(s.stopped, func() { cancel(process.ErrClosed) })()
	select {
	case s.decoders <- struct{}{}:
		defer func() { <-s.decoders }()
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	// Another request may have finished it since the first look.
	if picture, err := s.cached(ctx, key); picture != nil || err != nil {
		return picture, err
	}
	picture, size, err := s.decode(ctx, source, width, height, quality)
	if err != nil || s.cache == nil {
		return picture, err
	}
	if err := s.store(ctx, key, picture, size.Width, size.Height); err != nil {
		return nil, fmt.Errorf("%w: store: %w", process.ErrCache, err)
	}
	return picture, nil
}

// cached returns nil for a picture that is not there.
func (s *Service) cached(ctx context.Context, key string) ([]byte, error) {
	if s.cache == nil {
		return nil, nil
	}
	entry, err := s.cache.Get(ctx, key)
	if errors.Is(err, diskcache.ErrMiss) {
		return nil, nil
	}
	if err != nil && s.stopped.Err() != nil {
		return nil, process.ErrClosed
	}
	if err != nil {
		return nil, fmt.Errorf("%w: lookup: %w", process.ErrCache, err)
	}
	var picture bytes.Buffer
	_, err = picture.ReadFrom(entry)
	if err = errors.Join(err, entry.Close()); err != nil {
		return nil, fmt.Errorf("%w: read: %w", process.ErrCache, err)
	}
	return picture.Bytes(), nil
}

func (s *Service) store(ctx context.Context, key string, picture []byte, width, height int) (err error) {
	writer, err := s.cache.Create(ctx, key)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, writer.Close()) }()
	if _, err := writer.Write(picture); err != nil {
		return err
	}
	return writer.Commit(diskcache.Metadata{Width: width, Height: height, Format: string(process.WebP)})
}
