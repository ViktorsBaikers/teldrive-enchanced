package shares

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
)

func TestServiceValidationAndTokenHash(t *testing.T) {
	t.Parallel()
	if _, err := NewService(nil, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewService(nil) error = %v", err)
	}
	s := &Service{now: time.Now}
	past := time.Now().Add(-time.Minute)
	zero := int64(0)
	for _, input := range []CreateInput{
		{},
		{OwnerID: 1, FileID: uuid.New(), ExpiresAt: &past},
		{OwnerID: 1, FileID: uuid.New(), MaxDownloads: &zero},
	} {
		if _, err := s.Create(context.Background(), input); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Create(%#v) error = %v", input, err)
		}
	}
	late := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, call := range map[string]func() error{
		"Create": func() error {
			_, err := s.Create(t.Context(), CreateInput{OwnerID: 1, FileID: uuid.New(), ExpiresAt: &late})
			return err
		},
		"Update": func() error {
			_, err := s.Update(t.Context(), UpdateInput{OwnerID: 1, ShareID: uuid.New(), ExpiresAt: &late})
			return err
		},
		"CreateGrant": func() error {
			_, err := s.CreateGrant(t.Context(), GrantCreateInput{OwnerID: 1, GranteeID: 2, FileID: uuid.New(), ExpiresAt: &late})
			return err
		},
		"UpdateGrant": func() error {
			_, err := s.UpdateGrant(t.Context(), GrantUpdateInput{OwnerID: 1, GrantID: uuid.New(), ExpiresAt: &late})
			return err
		},
	} {
		if err := call(); !errors.Is(err, dbtypes.ErrDate) {
			t.Fatalf("%s(year 10000) error = %v", name, err)
		}
	}
	if _, err := s.List(context.Background(), ListInput{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("List() error = %v", err)
	}
	if err := s.Revoke(context.Background(), 0, uuid.Nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Revoke() error = %v", err)
	}
	if _, err := s.resolveRow(context.Background(), "", "", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("resolveRow(empty) error = %v", err)
	}
	if len(tokenHash("token")) != 32 {
		t.Fatal("tokenHash must be SHA-256")
	}
}
