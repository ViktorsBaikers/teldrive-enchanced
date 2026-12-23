package channels

import (
	"context"
	"errors"
	"testing"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestAdminValidation(t *testing.T) {
	t.Parallel()
	s := &Service{}
	if _, err := s.List(context.Background(), ListInput{}); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("List() error = %v", err)
	}
	if _, err := s.Create(context.Background(), 0, "name", false); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := s.Select(context.Background(), 0, 0); !errors.Is(err, ErrInvalidChannel) {
		t.Fatalf("Select() error = %v", err)
	}
	if err := s.Delete(context.Background(), 0, 0); !errors.Is(err, ErrInvalidChannel) {
		t.Fatalf("Delete() error = %v", err)
	}
}

// A user without the channel must not learn that another one deletes or deleted it.
func TestClosedChannelOfAnotherUserIsUnknown(t *testing.T) {
	pool := onepool.New(t, map[string]any{"GetChannelDeletionIntent": &sqlcgen.ChannelDeletionIntent{ChannelID: 9002, RequestedBy: 2002, State: "deleted"}})
	s := NewService(pool, struct{ Creator }{}, Config{})
	if _, err := s.Select(t.Context(), 1001, 9002); !errors.Is(err, ErrInvalidChannel) {
		t.Errorf("Select() error = %v", err)
	}
	if err := s.Delete(t.Context(), 1001, 9002); !errors.Is(err, ErrInvalidChannel) {
		t.Errorf("Delete() error = %v", err)
	}
}
