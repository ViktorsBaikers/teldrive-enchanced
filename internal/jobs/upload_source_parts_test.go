package jobs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/riverqueue/river"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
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

// All bytes are sent. While their parts end one after the other, each report still has all of them.
func TestUploadProgressKeepsAPartThatEnds(t *testing.T) {
	const parts, size = 20_000, 10
	tracker := newUploadProgressTracker(nil, 0, uuid.New(), UploadFileSource{Size: parts * size}, size, 4, parts, nil)
	_, _ = tracker.Write(make([]byte, parts*size))
	var senders sync.WaitGroup
	for range 4 {
		senders.Go(func() {
			for range parts / 4 {
				tracker.partCompleted(t.Context(), size)
				tracker.mu.Lock()
				uploaded := tracker.output.UploadedBytes
				tracker.mu.Unlock()
				if uploaded != parts*size {
					t.Errorf("reported %d bytes, want %d", uploaded, parts*size)
					return
				}
			}
		})
	}
	senders.Wait()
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

func TestPartsToSkip(t *testing.T) {
	part := func(no int32, state sqlcgen.UploadPartState, checksum string) *sqlcgen.UploadPart {
		return &sqlcgen.UploadPart{PartNo: no, State: state, Checksum: pgtype.Text{String: checksum, Valid: checksum != ""}}
	}
	const stored = sqlcgen.UploadPartStateStored
	open := part(2, sqlcgen.UploadPartStateFailed, "")
	none := []*sqlcgen.UploadPart{open}
	bare := []*sqlcgen.UploadPart{part(1, stored, ""), open}
	hashed := []*sqlcgen.UploadPart{part(1, stored, "aa"), open}
	for _, test := range []struct {
		name               string
		parts              []*sqlcgen.UploadPart
		count              int
		hashing            bool
		kind               string
		inspected, current string
		skip               int
		failure            string
		final              bool
	}{
		{"local", bare, 2, false, "local", "", "", 1, "", false},
		{"same strong ETag", bare, 2, false, "http", `"a"`, `"a"`, 1, "", false},
		{"other ETag", bare, 2, false, "http", `"a"`, `"b"`, 0, "source changed", false},
		{"ETag gone", bare, 2, false, "http", `"a"`, "", 0, "source changed", false},
		{"other ETag before the first part", none, 2, false, "http", `"a"`, `"b"`, 0, "source changed", false},
		{"weak ETag", bare, 2, false, "http", `W/"a"`, `W/"a"`, 0, "nothing proves", true},
		{"nothing to compare", bare, 2, false, "http", "", "", 0, "nothing proves", true},
		{"nothing to compare then", bare, 2, false, "http", "", `"a"`, 0, "nothing proves", true},
		{"nothing to compare, all stored", bare[:1], 1, false, "http", "", "", 1, "", false},
		{"first part, nothing to compare", none, 2, false, "http", "", "", 0, "", false},
		{"first part, weak ETag", none, 2, false, "http", `W/"a"`, `W/"b"`, 0, "", false},
		{"hashing on", hashed, 2, true, "http", `"a"`, `"b"`, 0, "", false},
		{"switched on", bare, 2, true, "local", "", "", 0, "hashing-enabled was changed", true},
		{"switched off", hashed, 2, false, "local", "", "", 0, "hashing-enabled was changed", true},
		{"switched on, all stored", bare[:1], 1, true, "local", "", "", 1, "", false},
		{"switched off, all stored", hashed[:1], 1, false, "local", "", "", 0, "", false},
	} {
		skip, err := partsToSkip(test.parts, test.count, test.hashing, UploadFileSource{Type: test.kind, Validator: test.current}, test.inspected)
		var canceled *river.JobCancelError
		if test.failure != "" {
			if !errors.Is(err, errInvalidUploadSource) || !strings.Contains(err.Error(), test.failure) || errors.As(err, &canceled) != test.final {
				t.Errorf("%s: error %v, final %t", test.name, err, canceled != nil)
			}
		} else if err != nil || len(skip) != test.skip || test.skip == 1 && !skip[1] {
			t.Errorf("%s: skip %v, error %v; want %d parts", test.name, skip, err, test.skip)
		}
	}
}
