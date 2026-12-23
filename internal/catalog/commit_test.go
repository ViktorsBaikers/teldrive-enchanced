package catalog

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tgdrive/teldrive/v2/internal/cache"
)

type lostCommit struct{ pgx.Tx }

func (lostCommit) Commit(context.Context) error { return errors.New("commit answer lost") }

func TestLostCommitAnswerDropsTheCachedFile(t *testing.T) {
	service := NewService(nil, cache.NewMemoryCache(1<<20))
	fileID := uuid.New()
	key := service.cacheKey("catalog", "file", int64(1001), fileID.String())
	if err := service.cache.Set(t.Context(), key, "old name", 0); err != nil {
		t.Fatal(err)
	}
	if err := service.CommitFiles(t.Context(), lostCommit{}, 1001, fileID); err == nil {
		t.Fatal("the commit error is lost")
	}
	var name string
	if err := service.cache.Get(t.Context(), key, &name); !errors.Is(err, cache.ErrNotFound) {
		t.Fatalf("cached file after a lost commit answer = %q, %v", name, err)
	}
}
