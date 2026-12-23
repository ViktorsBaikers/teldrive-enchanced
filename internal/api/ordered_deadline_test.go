package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tgdrive/teldrive/v2/internal/api/gen"
	"github.com/tgdrive/teldrive/v2/internal/db/sqlcgen"
	"github.com/tgdrive/teldrive/v2/internal/dbtypes"
	"github.com/tgdrive/teldrive/v2/internal/events"
	"github.com/tgdrive/teldrive/v2/internal/testutil/onepool"
)

func TestOrderedStreamThatExpiresBeforeItsHeadersIsRefused(t *testing.T) {
	proof := bearerProof(uuid.NewString())
	config := onepool.New(t, map[string]any{"GetOrderedEventState": &sqlcgen.GetOrderedEventStateRow{
		StreamEpoch: dbtypes.UUID(uuid.New()), OwnerIncarnation: dbtypes.UUID(proof.OwnerIncarnation),
	}}).Config()
	config.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		time.Sleep(time.Until(proof.ExpiresAt))
		return true, nil
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	service, err := events.NewService(pool, nil, events.Config{})
	if err != nil {
		t.Fatal(err)
	}
	proof.ExpiresAt = time.Now().Add(200 * time.Millisecond)
	ctx, err := withOrderedProof(context.Background(), proof)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	err = (&RawHandler{handler: &Handler{Events: service}}).streamOrderedEvents(ctx, gen.StreamEventsParams{}, recorder)
	var refused *Problem
	if !errors.As(err, &refused) || refused.Status != http.StatusUnauthorized || len(recorder.Header()) != 0 {
		t.Fatalf("expired stream = %v, headers %v, want 401 without headers", err, recorder.Header())
	}
}
