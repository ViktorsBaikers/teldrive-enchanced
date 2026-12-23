package jobs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
)

func TestSendSourcePartsConcurrency(t *testing.T) {
	data := make([]byte, 45)
	for i := range data {
		data[i] = byte(i)
	}
	failure := errors.New("part failed")
	for _, test := range []struct {
		name             string
		local            bool
		concurrency      int
		failPart         int32
		parallel, starts int
	}{
		{"local source", true, 4, 0, 4, 5},
		{"stream", false, 1, 0, 1, 5},
		{"local source, failed part", true, 2, 1, 2, 2},
		{"stream, failed part", false, 1, 2, 1, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tracker := newUploadProgressTracker(nil, 0, uuid.New(), UploadFileSource{Size: int64(len(data))}, 10, test.concurrency, 5, nil)
				stream := bytes.NewReader(data)
				source := func(int64, int64) io.Reader { return stream }
				if test.local {
					source = fileParts(bytes.NewReader(data))
				}
				var active, parallel, starts int
				got := make([]byte, len(data))
				mu := make(chan struct{}, 1)
				err := sendSourceParts(t.Context(), int64(len(data)), 10, test.concurrency, tracker, source, func(ctx context.Context, partNo int32, size int64, body io.Reader) error {
					mu <- struct{}{}
					active++
					starts++
					parallel = max(parallel, active)
					<-mu
					defer func() { mu <- struct{}{}; active--; <-mu }()
					offset := int(partNo-1) * 10
					if n, err := io.ReadFull(body, got[offset:offset+int(size)]); err != nil || int64(n) != size {
						return errors.Join(io.ErrUnexpectedEOF, err)
					}
					if partNo == test.failPart {
						time.Sleep(time.Second)
						return failure
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(2500 * time.Millisecond):
					}
					tracker.mu.Lock()
					defer tracker.mu.Unlock()
					if tracker.output.UploadedBytes < int64(offset%40)+size {
						t.Errorf("part %d: reported %d bytes while it is sent", partNo, tracker.output.UploadedBytes)
					}
					return nil
				})
				if want := map[bool]error{true: failure}[test.failPart != 0]; !errors.Is(err, want) {
					t.Fatalf("error = %v, want %v", err, want)
				}
				if parallel != test.parallel || starts != test.starts {
					t.Fatalf("%d parts at once, %d started; want %d and %d", parallel, starts, test.parallel, test.starts)
				}
				if test.failPart == 0 && (!bytes.Equal(got, data) || tracker.stored.Load() != int64(len(data)) || tracker.completed.Load() != 5) {
					t.Fatalf("stored %d bytes in %d parts, data equal: %t", tracker.stored.Load(), tracker.completed.Load(), bytes.Equal(got, data))
				}
			})
		})
	}
}

func TestSendSourcePartsRejectsAShortSource(t *testing.T) {
	tracker := newUploadProgressTracker(nil, 0, uuid.New(), UploadFileSource{Size: 20}, 10, 1, 2, nil)
	short := bytes.NewReader(make([]byte, 15))
	err := sendSourceParts(t.Context(), 20, 10, 1, tracker, func(int64, int64) io.Reader { return short }, func(_ context.Context, _ int32, _ int64, body io.Reader) error {
		_, err := io.Copy(io.Discard, body)
		return err
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("error = %v, want unexpected EOF", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := sendSourceParts(canceled, 20, 10, 1, tracker, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled error = %v", err)
	}
}

func TestSkippedPartsAreReadButNotSent(t *testing.T) {
	data := []byte("aaaabbbbccccdd")
	for _, local := range []bool{false, true} {
		tracker := newUploadProgressTracker(nil, 0, uuid.New(), UploadFileSource{Size: 14}, 4, 1, 4, nil)
		stream := bytes.NewReader(data)
		source := func(int64, int64) io.Reader { return stream }
		if local {
			source = fileParts(bytes.NewReader(data))
		}
		var sent string
		err := sendSourceParts(t.Context(), 14, 4, 1, tracker, source, skipParts(map[int32]bool{1: true, 3: true}, func(_ context.Context, _ int32, _ int64, body io.Reader) error {
			part, err := io.ReadAll(body)
			sent += string(part) + " "
			return err
		}))
		if err != nil || sent != "bbbb dd " || tracker.stored.Load() != 14 || tracker.completed.Load() != 4 {
			t.Fatalf("local %t: sent %q, %d bytes in %d parts, error %v", local, sent, tracker.stored.Load(), tracker.completed.Load(), err)
		}
	}
}

func TestSourceChanged(t *testing.T) {
	for _, test := range []struct {
		inspected, current string
		want               bool
	}{
		{`"a"`, `"a"`, false}, {`"a"`, `"b"`, true}, {`"a"`, "", true}, {`W/"a"`, `W/"a"`, true}, {"", "", false}, {"", `"a"`, false},
	} {
		if got := sourceChanged(test.inspected, test.current); got != test.want {
			t.Errorf("sourceChanged(%s, %s) = %t", test.inspected, test.current, got)
		}
	}
}
