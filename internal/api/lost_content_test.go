package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/logging"
	"github.com/tgdrive/teldrive/v2/internal/principal"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

func TestLostContentIsLoggedOncePerFileAndInterval(t *testing.T) {
	var lost lostContent
	start := time.Now()
	film := uuid.New()
	for _, step := range []struct {
		at       time.Duration
		repeated int
		due      bool
	}{{0, 0, true}, {time.Second, 0, false}, {lostContentInterval - 1, 0, false}, {lostContentInterval, 2, true}, {lostContentInterval + 1, 0, false}} {
		if repeated, due, _ := lost.count(start.Add(step.at), film); repeated != step.repeated || due != step.due {
			t.Errorf("after %v: repeated %d, due %t, want %d, %t", step.at, repeated, due, step.repeated, step.due)
		}
	}
	for i := range 2 * lostContentFiles {
		if _, due, _ := lost.count(start.Add(lostContentInterval+time.Duration(i)), uuid.New()); !due {
			t.Fatal("another file got no line")
		}
	}
	if len(lost.files) != lostContentFiles {
		t.Errorf("%d files kept, want %d", len(lost.files), lostContentFiles)
	}
	if _, due, _ := lost.count(start.Add(lostContentInterval+2), film); !due {
		t.Error("the oldest file was not the one to go")
	}
}

func TestTelegramIsAskedOncePerLostFileAndInterval(t *testing.T) {
	for _, count := range []int{300, lostContentFiles, lostContentFiles + 1, 5 * lostContentFiles} {
		var lost lostContent
		start := time.Now()
		files := make([]uuid.UUID, count)
		for i := range files {
			files[i] = uuid.New()
		}
		last := make(map[uuid.UUID]time.Time)
		asked := 0
		for minute := range 60 {
			for i, file := range files {
				now := start.Add(time.Duration(minute)*time.Minute + time.Duration(i))
				_, _, ask := lost.count(now, file)
				if !ask {
					continue
				}
				if before, ok := last[file]; ok && now.Sub(before) < lostContentInterval {
					t.Fatalf("%d lost files: one was asked for again after %v", count, now.Sub(before))
				}
				last[file] = now
				asked++
			}
		}
		if asked < min(count, lostContentFiles) || asked > 6*count {
			t.Errorf("%d lost files: Telegram was asked %d times in an hour", count, asked)
		}
	}
}

func TestFewLostFilesAreAskedForAtATime(t *testing.T) {
	var running, most, asked atomic.Int32
	release := make(chan struct{})
	lost := lostContent{mark: func(context.Context, *transfer.StoredPartError) error {
		now := running.Add(1)
		defer running.Add(-1)
		for seen := most.Load(); now > seen && !most.CompareAndSwap(seen, now); seen = most.Load() {
		}
		<-release
		asked.Add(1)
		return nil
	}}
	report := func(count int) {
		var readers sync.WaitGroup
		for range count {
			readers.Go(func() {
				lost.report(t.Context(), time.Now(), uuid.New(), "lost.mkv", &transfer.StoredPartError{})
			})
		}
		readers.Wait()
	}
	report(300)
	time.Sleep(20 * time.Millisecond)
	if got := running.Load(); got < 1 || got > lostContentMarks {
		t.Errorf("%d questions at a time, want 1 to %d", got, lostContentMarks)
	}
	close(release)
	for deadline := time.Now().Add(5 * time.Second); running.Load() > 0 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	before := asked.Load()
	time.Sleep(20 * time.Millisecond)
	report(1)
	time.Sleep(20 * time.Millisecond)
	if asked.Load() != before+1 || most.Load() > lostContentMarks {
		t.Errorf("after the first ones %d more questions, want 1; at most %d at a time", asked.Load()-before, most.Load())
	}
}

// A lost file that is on no list has its line in the journal, for its owner and not for the reader.
func TestLostContentThatIsNotListedIsToldToItsOwner(t *testing.T) {
	logger, journal := logging.WithJournal(slog.New(slog.NewTextHandler(io.Discard, nil)))
	previous := slog.Default()
	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(previous) })
	var answer error
	release := make(chan struct{})
	lost := lostContent{mark: func(context.Context, *transfer.StoredPartError) error {
		<-release
		return answer
	}}
	const owner, reader = 7, 8
	ctx := principal.WithIdentity(t.Context(), principal.Identity{UserID: reader})
	read := func() uuid.UUID {
		file := uuid.New()
		lost.report(ctx, time.Now(), file, "lost.mkv", &transfer.StoredPartError{UserID: owner})
		return file
	}
	settle := func() {
		for deadline := time.Now().Add(5 * time.Second); lost.marking.Load() > 0 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
	}
	told := func(event string, file uuid.UUID) {
		t.Helper()
		faults := journal.List(func(user, _ int64) bool { return user == owner })
		if len(faults) == 0 || faults[0].Event != event || faults[0].FileID != file.String() {
			t.Fatalf("the owner sees %+v, want %s for %s", faults, event, file)
		}
		if faults := journal.List(func(user, _ int64) bool { return user != owner }); len(faults) != 0 {
			t.Fatalf("others see %+v", faults)
		}
	}
	for range lostContentMarks {
		read()
	}
	if faults := journal.List(nil); len(faults) != 0 {
		t.Fatalf("files that go on the list have lines of their own: %+v", faults)
	}
	told("api.content_unavailable", read()) // Telegram is asked about too many already
	close(release)
	settle()
	answer = errors.New("flood wait")
	file := read()
	settle()
	told("api.lost_content_not_recorded", file)
}

func TestLostContentIsMarkedOncePerFileAndInterval(t *testing.T) {
	marked := make(chan [2]int64, 3)
	release := make(chan struct{})
	handler := NewRawHandler(&Handler{Downloader: transfer.NewDownloader(shortCatalog{file: lostFilm, parts: []*sqlcgen.FilePart{{
		PartNo: 1, ChannelID: 10, MessageID: 20,
		PlainSize: pgtype.Int8{Int64: 100, Valid: true}, StoredSize: pgtype.Int8{Int64: 100, Valid: true},
	}}}, missingStorage{}, nil)})
	handler.lost.mark = func(ctx context.Context, part *transfer.StoredPartError) error {
		<-release // the reader does not wait for the database
		if ctx.Err() != nil {
			t.Errorf("the mark ended with its request: %v", ctx.Err())
		}
		marked <- [2]int64{part.ChannelID, part.MessageID}
		return nil
	}
	film := uuid.New()
	for range 3 {
		ctx, cancel := context.WithCancel(t.Context())
		err := handler.streamFile(ctx, httptest.NewRecorder(), 1, film, lostFilm, gen.OptString{}, gen.OptETag{}, gen.OptString{}, false)
		cancel()
		if !isContentLost(err) {
			t.Fatalf("streamFile() error = %v", err)
		}
	}
	close(release)
	if got := <-marked; got != [2]int64{10, 20} {
		t.Errorf("marked channel and message %v, want 10 and 20", got)
	}
	time.Sleep(50 * time.Millisecond)
	if len(marked) != 0 {
		t.Error("the file was marked again within the interval")
	}
}

var lostFilm = &sqlcgen.File{
	ID: pgtype.UUID{Bytes: uuid.New(), Valid: true}, UserID: 1, Name: "lost.mkv", Kind: sqlcgen.FileKindFile, Status: sqlcgen.FileStatusActive,
	Size: pgtype.Int8{Int64: 100, Valid: true}, ModTime: pgtype.Timestamptz{Time: time.Now(), Valid: true},
}
