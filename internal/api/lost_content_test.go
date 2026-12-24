package api

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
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
		if repeated, due := lost.count(start.Add(step.at), film); repeated != step.repeated || due != step.due {
			t.Errorf("after %v: repeated %d, due %t, want %d, %t", step.at, repeated, due, step.repeated, step.due)
		}
	}
	for i := range 2 * lostContentFiles {
		if _, due := lost.count(start.Add(lostContentInterval+time.Duration(i)), uuid.New()); !due {
			t.Fatal("another file got no line")
		}
	}
	if len(lost.files) != lostContentFiles {
		t.Errorf("%d files kept, want %d", len(lost.files), lostContentFiles)
	}
	if _, due := lost.count(start.Add(lostContentInterval+2), film); !due {
		t.Error("the oldest file was not the one to go")
	}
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
