package api

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

const (
	lostContentInterval = 10 * time.Minute
	lostContentFiles    = 1000
	lostContentMarks    = 2                // at a time: each one opens a client of the owner
	lostContentMark     = 30 * time.Second // Telegram is asked once more
)

func isContentLost(err error) bool {
	return errors.Is(err, telegramstore.ErrMessageNotFound) || errors.Is(err, telegramstore.ErrDocumentNotFound)
}

type lostFile struct {
	logged   time.Time
	repeated int
}

// lostContent logs a file whose content is gone from Telegram once in lostContentInterval:
// players and mounts ask for such a file again and again.
type lostContent struct {
	mark    func(context.Context, *transfer.StoredPartError) error // puts the file on its owner's list
	marking atomic.Int32
	mu      sync.Mutex
	files   map[uuid.UUID]lostFile // at most lostContentFiles
}

func (l *lostContent) report(ctx context.Context, now time.Time, fileID uuid.UUID, name string, err error) {
	if notes := requestNotes(ctx); notes != nil {
		notes.Logged = true
	}
	repeated, due, ask := l.count(now, fileID)
	if !due {
		return
	}
	var part *transfer.StoredPartError
	asked := errors.As(err, &part) && l.mark != nil && ask
	if asked && l.marking.Add(1) > lostContentMarks {
		l.marking.Add(-1)
		asked = false
	}
	attrs := []any{
		"file_id", fileID,
		"name", name,
		"reason", "the content of this file is gone from Telegram",
		"consequence", "it cannot be played or downloaded; upload the file again",
		"repeated", repeated,
		"error_kind", ErrorKind(err),
		"request_id", middleware.GetReqID(ctx),
	}
	if part != nil {
		attrs = append(attrs, "user_id", part.UserID) // the owner, who need not be the reader
	}
	if !asked {
		// A later read or the orphan sweep makes up for it. Until then this line is all the owner gets.
		slog.WarnContext(ctx, "api.content_unavailable", append(attrs, "not_listed", true)...)
		return
	}
	slog.WarnContext(ctx, "api.content_unavailable", attrs...)
	go func() {
		defer l.marking.Add(-1)
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lostContentMark)
		defer cancel()
		if err := l.mark(ctx, part); err != nil {
			slog.WarnContext(ctx, "api.lost_content_not_recorded", "file_id", fileID, "user_id", part.UserID, "error_kind", ErrorKind(err))
		}
	}()
}

// count reports whether the file is due for a line, its failures since the last one, and whether to
// ask Telegram about it: not if it takes the place of a file of this interval, because a file that
// was dropped so early comes back as a new one.
func (l *lostContent) count(now time.Time, fileID uuid.UUID) (repeated int, due, ask bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	file, known := l.files[fileID]
	if known && now.Sub(file.logged) < lostContentInterval {
		file.repeated++
		l.files[fileID] = file
		return 0, false, false
	}
	if l.files == nil {
		l.files = make(map[uuid.UUID]lostFile)
	}
	ask = true
	if !known && len(l.files) >= lostContentFiles {
		oldest := fileID
		for id, other := range l.files {
			if oldest == fileID || other.logged.Before(l.files[oldest].logged) {
				oldest = id
			}
		}
		ask = now.Sub(l.files[oldest].logged) >= lostContentInterval
		delete(l.files, oldest)
	}
	l.files[fileID] = lostFile{logged: now}
	return file.repeated, true, ask
}
