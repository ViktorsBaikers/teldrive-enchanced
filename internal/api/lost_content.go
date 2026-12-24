package api

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/telegramstore"
	"github.com/tgdrive/teldrive/v2/internal/transfer"
)

const (
	lostContentInterval = 10 * time.Minute
	lostContentFiles    = 1000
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
	mark  func(context.Context, *transfer.StoredPartError) error // puts the file on its owner's list
	mu    sync.Mutex
	files map[uuid.UUID]lostFile // at most lostContentFiles
}

func (l *lostContent) report(ctx context.Context, now time.Time, fileID uuid.UUID, name string, err error) {
	if notes := requestNotes(ctx); notes != nil {
		notes.Logged = true
	}
	repeated, due := l.count(now, fileID)
	if !due {
		return
	}
	slog.WarnContext(ctx, "api.content_unavailable",
		"file_id", fileID,
		"name", name,
		"reason", "the content of this file is gone from Telegram",
		"consequence", "it cannot be played or downloaded; upload the file again",
		"repeated", repeated,
		"error_kind", ErrorKind(err),
		"request_id", middleware.GetReqID(ctx))
	var part *transfer.StoredPartError
	if l.mark == nil || !errors.As(err, &part) {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lostContentMark)
		defer cancel()
		if err := l.mark(ctx, part); err != nil {
			slog.WarnContext(ctx, "api.lost_content_not_recorded", "file_id", fileID, "error_kind", ErrorKind(err))
		}
	}()
}

// count reports whether the file is due for a line, and its failures since the last one.
func (l *lostContent) count(now time.Time, fileID uuid.UUID) (repeated int, due bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	file, known := l.files[fileID]
	if known && now.Sub(file.logged) < lostContentInterval {
		file.repeated++
		l.files[fileID] = file
		return 0, false
	}
	if l.files == nil {
		l.files = make(map[uuid.UUID]lostFile)
	}
	if !known && len(l.files) >= lostContentFiles {
		oldest := fileID
		for id, other := range l.files {
			if oldest == fileID || other.logged.Before(l.files[oldest].logged) {
				oldest = id
			}
		}
		delete(l.files, oldest)
	}
	l.files[fileID] = lostFile{logged: now}
	return file.repeated, true
}
