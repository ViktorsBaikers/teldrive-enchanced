package uploads

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/lifecycle"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestTransactionsNeedOneConnection(t *testing.T) {
	const reached = "reached the server"
	id, actor := uuid.New(), int64(1001)
	for _, test := range []struct {
		name    string
		answers map[string]any
		call    func(context.Context, *Service) error
	}{
		{"FailPart", map[string]any{
			"GetUploadSessionAnyOwner": &sqlcgen.UploadSession{ID: dbtypes.UUID(id), UserID: actor, State: sqlcgen.UploadStateOpen},
			"LockUploadSession":        errors.New(reached),
		}, func(ctx context.Context, s *Service) error {
			_, err := s.FailPart(ctx, FailPartInput{UploadID: id, PartNo: 1, LeaseToken: uuid.New(), ReceiptID: uuid.New(), ErrorCode: "failed"})
			return err
		}},
		{"Create", map[string]any{"GetRequestAdmissionForActor": errors.New(reached)}, func(ctx context.Context, s *Service) error {
			_, err := s.Create(ctx, CreateInput{UserID: actor, Name: "file", ExpectedSize: 1, Admission: &lifecycle.RequestAdmissionInput{
				Scope: lifecycle.RequestScope{ActorUserID: &actor}, RequestKey: uuid.New(),
			}})
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			pool := onepool.New(t, test.answers)
			s := NewService(pool)
			if err := s.BindLifecycle(lifecycle.NewService(pool, nil)); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if err := test.call(ctx, s); err == nil || !strings.Contains(err.Error(), reached) {
				t.Errorf("%s = %v", test.name, err)
			}
		})
	}
}
